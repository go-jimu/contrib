package pgx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-jimu/components/event"
	"github.com/go-jimu/components/event/outbox"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
	"github.com/jackc/pgx/v5"
)

// DefaultTable is the table a Store uses without WithTable.
const DefaultTable = "outbox_records"

// purgeBatch bounds the rows one Purge statement deletes, so a large purge
// holds locks briefly.
const purgeBatch = 1000

// insertBatch bounds the records one INSERT statement writes, well below
// PostgreSQL's 65535 bind parameters.
const insertBatch = 1000

// maxLastErrorBytes caps the last_error Retry and Fail store, so an
// oversized cause never bloats the row.
const maxLastErrorBytes = 65535

// Status values inlined into statements, so the planner matches them to the
// partial indexes. See "Table".
const (
	pending = int(outbox.StatusPending)
	done    = int(outbox.StatusDone)
	failed  = int(outbox.StatusFailed)
)

// indexSuffixes name the indexes of a table, after the table name.
var indexSuffixes = []string{"_pending_idx", "_failed_idx", "_done_idx"}

// tableName accepts a lower case identifier that, with the longest index
// suffix, fits PostgreSQL's 63-byte identifier limit.
var tableName = regexp.MustCompile(fmt.Sprintf(`^[a-z_][a-z0-9_]{0,%d}$`, 62-len("_pending_idx")))

// Store is an outbox.Store in a PostgreSQL table of db; see the package
// documentation. Its methods are safe for concurrent use.
type Store struct {
	db    *jimupgx.DB
	table string
}

var _ outbox.Store = (*Store)(nil)

// Option configures New.
type Option func(*Store)

// WithTable sets the table name, DefaultTable by default. See "Table" for the
// names it accepts.
func WithTable(name string) Option {
	return func(s *Store) { s.table = name }
}

// New returns the Store of db. It returns ErrNilDB or ErrInvalidTable.
func New(db *jimupgx.DB, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	s := &Store{db: db, table: DefaultTable}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if !tableName.MatchString(s.table) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidTable, s.table)
	}
	return s, nil
}

// Schema returns the statements that create the Store's table and its
// indexes, for a migration tool. See "Table".
func (s *Store) Schema() string {
	t := s.table
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s (
  id              TEXT COLLATE "C" NOT NULL PRIMARY KEY CHECK (char_length(id) <= 64),
  handler         TEXT COLLATE "C" NOT NULL CHECK (char_length(handler) <= 191),
  events          JSON         NOT NULL,
  event_count     INTEGER      NOT NULL,
  progress        INTEGER      NOT NULL,
  status          SMALLINT     NOT NULL,
  attempts        INTEGER      NOT NULL,
  lease_owner     TEXT COLLATE "C" NOT NULL CHECK (char_length(lease_owner) <= 191),
  lease_until     TIMESTAMPTZ  NOT NULL,
  next_attempt_at TIMESTAMPTZ  NOT NULL,
  last_error      TEXT         NOT NULL,
  trace           JSONB,
  created_at      TIMESTAMPTZ  NOT NULL,
  updated_at      TIMESTAMPTZ  NOT NULL
);
CREATE INDEX IF NOT EXISTS %[2]s ON %[1]s (handler, next_attempt_at) WHERE status = %[5]d;
CREATE INDEX IF NOT EXISTS %[3]s ON %[1]s (created_at) WHERE status = %[6]d;
CREATE INDEX IF NOT EXISTS %[4]s ON %[1]s (updated_at) WHERE status = %[7]d;
`, quote(t), quote(t+indexSuffixes[0]), quote(t+indexSuffixes[1]), quote(t+indexSuffixes[2]), pending, failed, done)
}

// CreateTable runs Schema on the connection pool.
func (s *Store) CreateTable(ctx context.Context) error {
	session, err := s.db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.Exec(ctx, s.Schema())
	return err
}

// columns lists the columns a record is read from, in scan order.
const columns = "id, handler, events, event_count, progress, status, attempts, lease_owner, " +
	"lease_until, next_attempt_at, last_error, trace, created_at, updated_at"

// insertColumns is the number of columns Insert writes.
const insertColumns = 14

// storedEvent is the JSON form of one event in the events column.
type storedEvent struct {
	Kind    event.Kind      `json:"kind"`
	Payload json.RawMessage `json:"payload"`
}

// Insert implements outbox.Store: it writes through db.TxSession, so it
// returns transaction.ErrNoTransaction outside a transaction.
func (s *Store) Insert(ctx context.Context, records []outbox.Record) error {
	session, err := s.db.TxSession(ctx)
	if err != nil {
		return err
	}
	for chunk := range slices.Chunk(records, insertBatch) {
		values := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*insertColumns)
		for i, r := range chunk {
			events, err := encodeEvents(r)
			if err != nil {
				return err
			}
			trace, err := encodeTrace(r)
			if err != nil {
				return err
			}
			values[i] = placeholders(i*insertColumns, insertColumns)
			args = append(args, r.ID, r.Handler, events, len(r.Events), r.Progress, int(r.Status), r.Attempts,
				r.LeaseOwner, r.LeaseUntil, r.NextAttemptAt, sanitize(r.LastError), trace, r.CreatedAt, r.UpdatedAt)
		}
		query := fmt.Sprintf("INSERT INTO %s (%s) VALUES %s", quote(s.table), columns, strings.Join(values, ", "))
		if _, err := session.Exec(ctx, query, args...); err != nil {
			return err
		}
	}
	return nil
}

// Claim implements outbox.Store in one statement, which locks the due
// records with FOR UPDATE SKIP LOCKED and leases them. On db.Session, it
// commits on its own when ctx is in no transaction.
func (s *Store) Claim(ctx context.Context, req outbox.ClaimRequest) ([]outbox.Record, error) {
	if len(req.Handlers) == 0 || req.Limit <= 0 {
		return nil, nil
	}
	session, err := s.db.Session(ctx)
	if err != nil {
		return nil, err
	}
	query := fmt.Sprintf(`WITH due AS MATERIALIZED (
  SELECT id FROM %[1]s
  WHERE status = %[2]d AND handler = ANY($1) AND next_attempt_at <= $2 AND lease_until <= $2
  ORDER BY created_at, id LIMIT $3
  FOR UPDATE SKIP LOCKED
)
UPDATE %[1]s AS r SET lease_owner = $4, lease_until = $5, attempts = r.attempts + 1, updated_at = $6
FROM due WHERE r.id = due.id
RETURNING %[3]s`, quote(s.table), pending, qualified("r", columns))
	records, err := s.query(ctx, session, query, req.Handlers, req.Now, req.Limit, req.Owner, req.LeaseUntil, time.Now())
	if err != nil {
		return nil, err
	}
	// RETURNING follows no order; Claim returns the oldest first.
	slices.SortFunc(records, func(a, b outbox.Record) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	return records, nil
}

// Advance implements outbox.Store: on db.Session, it joins the transaction
// ctx is in, where its row lock holds the record until that transaction
// ends, and returns transaction.ErrForeignTransaction in another DB's.
func (s *Store) Advance(ctx context.Context, lease outbox.Lease, progress int) error {
	return s.fenced(ctx, lease, "progress = GREATEST(progress, $1)", progress)
}

// Complete implements outbox.Store.
func (s *Store) Complete(ctx context.Context, lease outbox.Lease) error {
	return s.fenced(ctx, lease, fmt.Sprintf("status = %d, lease_owner = '', lease_until = $1", done), time.Time{})
}

// Retry implements outbox.Store.
func (s *Store) Retry(ctx context.Context, lease outbox.Lease, nextAttemptAt time.Time, cause string) error {
	return s.fenced(ctx, lease, "next_attempt_at = $1, last_error = $2, lease_owner = '', lease_until = $3",
		nextAttemptAt, sanitize(cause), time.Time{})
}

// Fail implements outbox.Store.
func (s *Store) Fail(ctx context.Context, lease outbox.Lease, cause string) error {
	return s.fenced(ctx, lease, fmt.Sprintf("status = %d, last_error = $1, lease_owner = '', lease_until = $2", failed),
		sanitize(cause), time.Time{})
}

// RetryFailed implements outbox.Store.
func (s *Store) RetryFailed(ctx context.Context, handlers []string, at time.Time) (int, error) {
	if len(handlers) == 0 {
		return 0, nil
	}
	n, err := s.affected(ctx, fmt.Sprintf(
		"UPDATE %s SET status = %d, next_attempt_at = $1, updated_at = $2 WHERE status = %d AND handler = ANY($3)",
		quote(s.table), pending, failed), at, time.Now(), handlers)
	return int(n), err
}

// Skip implements outbox.Store.
func (s *Store) Skip(ctx context.Context, id string, index int) error {
	n, err := s.affected(ctx, fmt.Sprintf(
		"UPDATE %s SET progress = $1, status = CASE WHEN $1 >= event_count THEN %d ELSE %d END, "+
			"lease_owner = '', lease_until = $2, updated_at = $3 WHERE id = $4 AND progress = $5 AND status IN (%d, %d)",
		quote(s.table), done, pending, pending, failed),
		index+1, time.Time{}, time.Now(), id, index)
	if err != nil {
		return err
	}
	if n == 0 {
		return outbox.ErrRecordNotFound
	}
	return nil
}

// Purge implements outbox.Store, deleting in batches. A batch skips the
// records another transaction has locked.
func (s *Store) Purge(ctx context.Context, before time.Time) (int64, error) {
	query := fmt.Sprintf(`WITH doomed AS MATERIALIZED (
  SELECT id FROM %[1]s WHERE status = %[2]d AND updated_at < $1 LIMIT %[3]d FOR UPDATE SKIP LOCKED
)
DELETE FROM %[1]s AS r USING doomed WHERE r.id = doomed.id`, quote(s.table), done, purgeBatch)
	var total int64
	for {
		n, err := s.affected(ctx, query, before)
		total += n
		if err != nil || n < purgeBatch {
			return total, err
		}
	}
}

// Counts implements outbox.Store, reading each status through its partial
// index.
func (s *Store) Counts(ctx context.Context) ([]outbox.Count, error) {
	session, err := s.db.Session(ctx)
	if err != nil {
		return nil, err
	}
	count := func(status int) string {
		return fmt.Sprintf("SELECT handler, %[2]d AS status, COUNT(*), MIN(created_at) FROM %[1]s WHERE status = %[2]d GROUP BY handler",
			quote(s.table), status)
	}
	query := count(pending) + " UNION ALL " + count(failed) + " ORDER BY handler, status"
	rows, err := session.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (outbox.Count, error) {
		var (
			c       outbox.Count
			status  int16
			records int64
			oldest  time.Time
		)
		if err := row.Scan(&c.Handler, &status, &records, &oldest); err != nil {
			return outbox.Count{}, err
		}
		c.Status, c.Records, c.Oldest = outbox.Status(status), int(records), fromTime(oldest)
		return c, nil
	})
}

// Failed implements outbox.Store.
func (s *Store) Failed(ctx context.Context, limit int) ([]outbox.Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	session, err := s.db.Session(ctx)
	if err != nil {
		return nil, err
	}
	return s.query(ctx, session, fmt.Sprintf("SELECT %s FROM %s WHERE status = %d ORDER BY created_at, id LIMIT $1",
		columns, quote(s.table), failed), limit)
}

// fenced applies set, whose placeholders are $1 to $len(args), to the record
// while lease holds, and returns outbox.ErrLeaseLost otherwise.
func (s *Store) fenced(ctx context.Context, lease outbox.Lease, set string, args ...any) error {
	k := len(args)
	query := fmt.Sprintf("UPDATE %s SET %s, updated_at = $%d WHERE id = $%d AND status = %d AND lease_owner = $%d AND attempts = $%d",
		quote(s.table), set, k+1, k+2, pending, k+3, k+4)
	n, err := s.affected(ctx, query, append(args, time.Now(), lease.RecordID, lease.Owner, lease.Attempt)...)
	if err != nil {
		return err
	}
	if n == 0 {
		return outbox.ErrLeaseLost
	}
	return nil
}

// affected runs one statement on db.Session, joining ctx's transaction when
// there is one, and returns the rows it affected.
func (s *Store) affected(ctx context.Context, query string, args ...any) (int64, error) {
	session, err := s.db.Session(ctx)
	if err != nil {
		return 0, err
	}
	tag, err := session.Exec(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// query runs a statement that returns columns and decodes its records.
func (s *Store) query(ctx context.Context, session jimupgx.Executor, query string, args ...any) ([]outbox.Record, error) {
	rows, err := session.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRecord)
}

func scanRecord(row pgx.CollectableRow) (outbox.Record, error) {
	var (
		r                                outbox.Record
		events, trace                    []byte
		eventCount                       int
		status                           int16
		leaseUntil, nextAttempt, created time.Time
		updated                          time.Time
	)
	if err := row.Scan(&r.ID, &r.Handler, &events, &eventCount, &r.Progress, &status, &r.Attempts, &r.LeaseOwner,
		&leaseUntil, &nextAttempt, &r.LastError, &trace, &created, &updated); err != nil {
		return outbox.Record{}, err
	}
	var stored []storedEvent
	if err := json.Unmarshal(events, &stored); err != nil {
		return outbox.Record{}, fmt.Errorf("outbox pgx: record %s: events: %w", r.ID, err)
	}
	r.Events = make([]outbox.EncodedEvent, len(stored))
	for i, e := range stored {
		r.Events[i] = outbox.EncodedEvent{Kind: e.Kind, Payload: []byte(e.Payload)}
	}
	if trace != nil {
		if err := json.Unmarshal(trace, &r.Trace); err != nil {
			return outbox.Record{}, fmt.Errorf("outbox pgx: record %s: trace: %w", r.ID, err)
		}
	}
	r.Status = outbox.Status(status)
	r.LeaseUntil, r.NextAttemptAt = fromTime(leaseUntil), fromTime(nextAttempt)
	r.CreatedAt, r.UpdatedAt = fromTime(created), fromTime(updated)
	return r, nil
}

// encodeEvents returns the events column of r: a JSON array of kind and
// payload, with each payload kept as JSON rather than escaped.
func encodeEvents(r outbox.Record) (string, error) {
	stored := make([]storedEvent, len(r.Events))
	for i, e := range r.Events {
		stored[i] = storedEvent{Kind: e.Kind, Payload: e.Payload}
	}
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(stored); err != nil {
		return "", fmt.Errorf("outbox pgx: record %s: events must be JSON: %w", r.ID, err)
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

// encodeTrace returns the trace column of r, nil for SQL NULL when r has no
// trace.
func encodeTrace(r outbox.Record) (any, error) {
	if r.Trace == nil {
		return nil, nil
	}
	b, err := json.Marshal(r.Trace)
	if err != nil {
		return nil, fmt.Errorf("outbox pgx: record %s: trace: %w", r.ID, err)
	}
	return string(b), nil
}

// sanitize makes a cause storable in a TEXT column: valid UTF-8 without NUL
// bytes, which PostgreSQL rejects, cut to maxLastErrorBytes on a rune
// boundary. A cause the database refused would leave the record leased
// until its lease expired, to fail the same way on the next attempt.
func sanitize(s string) string {
	s = strings.ToValidUTF8(s, "�")
	s = strings.ReplaceAll(s, "\x00", "�")
	if len(s) <= maxLastErrorBytes {
		return s
	}
	n := maxLastErrorBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// placeholders returns "($from+1, ..., $from+n)".
func placeholders(from, n int) string {
	var b strings.Builder
	b.WriteByte('(')
	for i := 1; i <= n; i++ {
		if i > 1 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "$%d", from+i)
	}
	b.WriteByte(')')
	return b.String()
}

// qualified prefixes each column of list with alias.
func qualified(alias, list string) string {
	cols := strings.Split(list, ", ")
	for i, c := range cols {
		cols[i] = alias + "." + c
	}
	return strings.Join(cols, ", ")
}

// quote returns name as a quoted identifier; New allows only names that
// need no escaping.
func quote(name string) string {
	return `"` + name + `"`
}

// fromTime returns t, or the zero time.Time for the zero instant, which
// stands for unset. See "Table".
func fromTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t
}
