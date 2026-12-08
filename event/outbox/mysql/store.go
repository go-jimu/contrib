package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-jimu/components/event"
	"github.com/go-jimu/components/event/outbox"
	jimumysql "github.com/go-jimu/contrib/transaction/mysql"
)

// DefaultTable is the table a Store uses without WithTable.
const DefaultTable = "outbox_records"

// purgeBatch bounds the rows one Purge statement deletes, so a large purge
// holds locks briefly.
const purgeBatch = 1000

// maxLastErrorBytes caps the last_error column. See "Table".
const maxLastErrorBytes = 65535

// Character lengths of the id column and of the handler and lease_owner
// columns.
const (
	idLength  = 64
	keyLength = 191
)

var tableName = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)

// Store is an outbox.Store in a MySQL table of db. Its methods are safe for
// concurrent use.
type Store struct {
	db    *jimumysql.DB
	table string
}

var _ outbox.Store = (*Store)(nil)

// Option configures New.
type Option func(*Store)

// WithTable sets the table name, DefaultTable by default.
func WithTable(name string) Option {
	return func(s *Store) { s.table = name }
}

// New returns the Store of db. It returns ErrNilDB or ErrInvalidTable.
func New(db *jimumysql.DB, opts ...Option) (*Store, error) {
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

// Schema returns the CREATE TABLE statement of the Store's table, for a
// migration tool.
func (s *Store) Schema() string {
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS `%s` ("+`
  id              VARCHAR(64)  NOT NULL,
  handler         VARCHAR(191) NOT NULL,
  events          LONGTEXT     NOT NULL,
  event_count     INT          NOT NULL,
  progress        INT          NOT NULL,
  status          TINYINT      NOT NULL,
  attempts        INT          NOT NULL,
  lease_owner     VARCHAR(191) NOT NULL,
  lease_until     BIGINT       NOT NULL,
  next_attempt_at BIGINT       NOT NULL,
  last_error      MEDIUMTEXT   NOT NULL,
  trace           TEXT         NOT NULL,
  created_at      BIGINT       NOT NULL,
  updated_at      BIGINT       NOT NULL,
  PRIMARY KEY (id),
  KEY idx_due (status, handler, next_attempt_at, lease_until, created_at),
  KEY idx_counts (status, handler, created_at),
  KEY idx_created (status, created_at),
  KEY idx_updated (status, updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`, s.table)
}

// CreateTable creates the Store's table when it does not exist.
func (s *Store) CreateTable(ctx context.Context) error {
	return s.exec(ctx, s.Schema())
}

// row is one record as stored.
type row struct {
	ID            string
	Handler       string
	Events        string
	EventCount    int
	Progress      int
	Status        int
	Attempts      int
	LeaseOwner    string
	LeaseUntil    int64
	NextAttemptAt int64
	LastError     string
	Trace         string
	CreatedAt     int64
	UpdatedAt     int64
}

// columns lists the columns of row in field order, as find scans them.
const columns = "id, handler, events, event_count, progress, status, attempts, lease_owner, " +
	"lease_until, next_attempt_at, last_error, trace, created_at, updated_at"

// fields returns the destinations of columns, in order.
func (r *row) fields() []any {
	return []any{&r.ID, &r.Handler, &r.Events, &r.EventCount, &r.Progress, &r.Status, &r.Attempts,
		&r.LeaseOwner, &r.LeaseUntil, &r.NextAttemptAt, &r.LastError, &r.Trace, &r.CreatedAt, &r.UpdatedAt}
}

// storedEvent is the JSON form of one event in the events column.
type storedEvent struct {
	Kind    event.Kind      `json:"kind"`
	Payload json.RawMessage `json:"payload"`
}

// CheckTransaction implements outbox.Store: it resolves the session Insert
// writes through, and writes nothing. See "Transactions".
func (s *Store) CheckTransaction(ctx context.Context) error {
	_, err := s.db.TxSession(ctx)
	return err
}

// Insert implements outbox.Store. See "Transactions".
func (s *Store) Insert(ctx context.Context, records []outbox.Record) error {
	session, err := s.db.TxSession(ctx)
	if err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}
	placeholders := make([]string, len(records))
	args := []any{}
	for i, r := range records {
		if err := checkKey("record ID", r.ID, idLength); err != nil {
			return err
		}
		if err := checkKey("handler", r.Handler, keyLength); err != nil {
			return err
		}
		if err := checkKey("lease owner", r.LeaseOwner, keyLength); err != nil {
			return err
		}
		stored, err := toRow(r)
		if err != nil {
			return err
		}
		placeholders[i] = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
		args = append(args, stored.ID, stored.Handler, stored.Events, stored.EventCount, stored.Progress,
			stored.Status, stored.Attempts, stored.LeaseOwner, stored.LeaseUntil, stored.NextAttemptAt,
			stored.LastError, stored.Trace, stored.CreatedAt, stored.UpdatedAt)
	}
	query := fmt.Sprintf("INSERT INTO `%s` (%s) VALUES %s", s.table, columns, strings.Join(placeholders, ", "))
	_, err = session.ExecContext(ctx, query, args...)
	return err
}

// Claim implements outbox.Store, in a transaction of its own.
func (s *Store) Claim(ctx context.Context, req outbox.ClaimRequest) ([]outbox.Record, error) {
	if len(req.Handlers) == 0 || req.Limit <= 0 {
		return nil, nil
	}
	if err := checkKey("lease owner", req.Owner, keyLength); err != nil {
		return nil, err
	}
	var claimed []outbox.Record
	err := s.db.Manager().Within(ctx, func(ctx context.Context) error {
		session, err := s.db.TxSession(ctx)
		if err != nil {
			return err
		}
		handlers, handlerArgs := in(req.Handlers)
		ids, err := scanAll(ctx, session, func(rows *sql.Rows) (string, error) {
			var id string
			err := rows.Scan(&id)
			return id, err
		}, fmt.Sprintf(
			"SELECT id FROM `%s` WHERE status = ? AND handler IN (%s) AND next_attempt_at <= ? AND lease_until <= ? "+
				"ORDER BY created_at, id LIMIT ? FOR UPDATE SKIP LOCKED", s.table, handlers),
			append(append([]any{int(outbox.StatusPending)}, handlerArgs...),
				micros(req.Now), micros(req.Now), req.Limit)...)
		if err != nil || len(ids) == 0 {
			return err
		}
		idList, idArgs := in(ids)
		update := fmt.Sprintf("UPDATE `%s` SET lease_owner = ?, lease_until = ?, attempts = attempts + 1, updated_at = ? "+
			"WHERE id IN (%s)", s.table, idList)
		if _, err := session.ExecContext(ctx, update, append([]any{req.Owner, micros(req.LeaseUntil), now()}, idArgs...)...); err != nil {
			return err
		}
		claimed, err = s.find(ctx, session, fmt.Sprintf("id IN (%s) ORDER BY created_at, id", idList), idArgs...)
		return err
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

// Advance implements outbox.Store. See "Transactions".
func (s *Store) Advance(ctx context.Context, lease outbox.Lease, progress int) error {
	return s.fenced(ctx, lease, "progress = GREATEST(progress, ?)", progress)
}

// Complete implements outbox.Store.
func (s *Store) Complete(ctx context.Context, lease outbox.Lease) error {
	return s.fenced(ctx, lease, "status = ?, lease_owner = '', lease_until = 0", int(outbox.StatusDone))
}

// Retry implements outbox.Store.
func (s *Store) Retry(ctx context.Context, lease outbox.Lease, nextAttemptAt time.Time, cause string) error {
	return s.fenced(ctx, lease, "next_attempt_at = ?, last_error = ?, lease_owner = '', lease_until = 0",
		micros(nextAttemptAt), truncateUTF8(cause, maxLastErrorBytes))
}

// Fail implements outbox.Store.
func (s *Store) Fail(ctx context.Context, lease outbox.Lease, cause string) error {
	return s.fenced(ctx, lease, "status = ?, last_error = ?, lease_owner = '', lease_until = 0",
		int(outbox.StatusFailed), truncateUTF8(cause, maxLastErrorBytes))
}

// RetryFailed implements outbox.Store.
func (s *Store) RetryFailed(ctx context.Context, handlers []string, at time.Time) (int, error) {
	if len(handlers) == 0 {
		return 0, nil
	}
	placeholders, handlerArgs := in(handlers)
	n, err := s.affected(ctx, fmt.Sprintf(
		"UPDATE `%s` SET status = ?, next_attempt_at = ?, updated_at = ? WHERE status = ? AND handler IN (%s)",
		s.table, placeholders),
		append([]any{int(outbox.StatusPending), micros(at), now(), int(outbox.StatusFailed)}, handlerArgs...)...)
	return int(n), err
}

// Skip implements outbox.Store.
func (s *Store) Skip(ctx context.Context, id string, index int) error {
	n, err := s.affected(ctx, fmt.Sprintf(
		"UPDATE `%s` SET progress = ?, status = IF(? >= event_count, ?, ?), lease_owner = '', lease_until = 0, updated_at = ? "+
			"WHERE id = ? AND progress = ? AND status IN (?, ?)", s.table),
		index+1, index+1, int(outbox.StatusDone), int(outbox.StatusPending), now(),
		id, index, int(outbox.StatusPending), int(outbox.StatusFailed))
	if err != nil {
		return err
	}
	if n == 0 {
		return outbox.ErrRecordNotFound
	}
	return nil
}

// Purge implements outbox.Store, deleting in batches.
func (s *Store) Purge(ctx context.Context, before time.Time) (int64, error) {
	var total int64
	for {
		n, err := s.affected(ctx, fmt.Sprintf("DELETE FROM `%s` WHERE status = ? AND updated_at < ? LIMIT %d", s.table, purgeBatch),
			int(outbox.StatusDone), micros(before))
		total += n
		if err != nil || n < purgeBatch {
			return total, err
		}
	}
}

// Counts implements outbox.Store.
func (s *Store) Counts(ctx context.Context) ([]outbox.Count, error) {
	session, err := s.db.Session(ctx)
	if err != nil {
		return nil, err
	}
	return scanAll(ctx, session, func(rows *sql.Rows) (outbox.Count, error) {
		var (
			count  outbox.Count
			status int
			oldest int64
		)
		if err := rows.Scan(&count.Handler, &status, &count.Records, &oldest); err != nil {
			return outbox.Count{}, err
		}
		count.Status, count.Oldest = outbox.Status(status), fromMicros(oldest)
		return count, nil
	}, fmt.Sprintf("SELECT handler, status, COUNT(*) AS records, MIN(created_at) AS oldest FROM `%s` "+
		"WHERE status IN (?, ?) GROUP BY handler, status ORDER BY handler, status", s.table),
		int(outbox.StatusPending), int(outbox.StatusFailed))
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
	return s.find(ctx, session, "status = ? ORDER BY created_at, id LIMIT ?", int(outbox.StatusFailed), limit)
}

// fenced applies set to the record while lease holds, and returns
// outbox.ErrLeaseLost otherwise. GREATEST(updated_at + 1, ?) always changes
// the row, since MySQL counts only changed rows as affected.
func (s *Store) fenced(ctx context.Context, lease outbox.Lease, set string, args ...any) error {
	query := fmt.Sprintf("UPDATE `%s` SET %s, updated_at = GREATEST(updated_at + 1, ?) WHERE id = ? AND status = ? AND lease_owner = ? AND attempts = ?",
		s.table, set)
	args = append(args, now(), lease.RecordID, int(outbox.StatusPending), lease.Owner, lease.Attempt)
	n, err := s.affected(ctx, query, args...)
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
	result, err := session.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (s *Store) exec(ctx context.Context, query string) error {
	_, err := s.affected(ctx, query)
	return err
}

func (s *Store) find(ctx context.Context, session jimumysql.Executor, where string, args ...any) ([]outbox.Record, error) {
	query := fmt.Sprintf("SELECT %s FROM `%s` WHERE %s", columns, s.table, where)
	return scanAll(ctx, session, func(rows *sql.Rows) (outbox.Record, error) {
		var r row
		if err := rows.Scan(r.fields()...); err != nil {
			return outbox.Record{}, err
		}
		return fromRow(r)
	}, query, args...)
}

// scanAll runs query on session and returns every row, each read by scan;
// an empty slice, not nil, when no row matches.
func scanAll[T any](ctx context.Context, session jimumysql.Executor, scan func(*sql.Rows) (T, error), query string, args ...any) ([]T, error) {
	rows, err := session.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	values := []T{}
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, v)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return values, nil
}

func toRow(r outbox.Record) (row, error) {
	events := make([]storedEvent, len(r.Events))
	for i, e := range r.Events {
		events[i] = storedEvent{Kind: e.Kind, Payload: e.Payload}
	}
	encoded, err := json.Marshal(events)
	if err != nil {
		return row{}, fmt.Errorf("outbox mysql: record %s: events must be JSON: %w", r.ID, err)
	}
	trace := ""
	if r.Trace != nil {
		b, err := json.Marshal(r.Trace)
		if err != nil {
			return row{}, err
		}
		trace = string(b)
	}
	return row{
		ID: r.ID, Handler: r.Handler, Events: string(encoded), EventCount: len(r.Events),
		Progress: r.Progress, Status: int(r.Status), Attempts: r.Attempts, LeaseOwner: r.LeaseOwner,
		LeaseUntil: micros(r.LeaseUntil), NextAttemptAt: micros(r.NextAttemptAt), LastError: r.LastError,
		Trace: trace, CreatedAt: micros(r.CreatedAt), UpdatedAt: micros(r.UpdatedAt),
	}, nil
}

func fromRow(r row) (outbox.Record, error) {
	var events []storedEvent
	if err := json.Unmarshal([]byte(r.Events), &events); err != nil {
		return outbox.Record{}, fmt.Errorf("outbox mysql: record %s: events: %w", r.ID, err)
	}
	encoded := make([]outbox.EncodedEvent, len(events))
	for i, e := range events {
		encoded[i] = outbox.EncodedEvent{Kind: e.Kind, Payload: []byte(e.Payload)}
	}
	var trace map[string]string
	if r.Trace != "" {
		if err := json.Unmarshal([]byte(r.Trace), &trace); err != nil {
			return outbox.Record{}, fmt.Errorf("outbox mysql: record %s: trace: %w", r.ID, err)
		}
	}
	return outbox.Record{
		ID: r.ID, Handler: r.Handler, Events: encoded, Progress: r.Progress, Status: outbox.Status(r.Status),
		Attempts: r.Attempts, LeaseOwner: r.LeaseOwner, LeaseUntil: fromMicros(r.LeaseUntil),
		NextAttemptAt: fromMicros(r.NextAttemptAt), LastError: r.LastError, Trace: trace,
		CreatedAt: fromMicros(r.CreatedAt), UpdatedAt: fromMicros(r.UpdatedAt),
	}, nil
}

// in returns "?, ?, ..." and the args for an IN list.
func in[T any](values []T) (string, []any) {
	args := make([]any, len(values))
	for i, v := range values {
		args[i] = v
	}
	return strings.TrimSuffix(strings.Repeat("?, ", len(values)), ", "), args
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func now() int64 { return micros(time.Now()) }

// micros stores t as Unix microseconds, the zero time as 0.
func micros(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMicro()
}

func fromMicros(us int64) time.Time {
	if us == 0 {
		return time.Time{}
	}
	return time.UnixMicro(us)
}

// checkKey returns ErrInvalidKey when value is not valid UTF-8 or has more
// characters, as MySQL counts them, than limit. See "Table".
func checkKey(column, value string, limit int) error {
	if !utf8.ValidString(value) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidKey, column)
	}
	if n := utf8.RuneCountInString(value); n > limit {
		return fmt.Errorf("%w: %s has %d characters, the column holds %d", ErrInvalidKey, column, n, limit)
	}
	return nil
}
