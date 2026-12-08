package pgx

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/go-jimu/components/idempotency"
	"github.com/go-jimu/components/transaction"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DefaultTable is the table a Store uses without WithTable.
const DefaultTable = "idempotency_records"

// purgeBatch bounds the rows one Purge statement deletes, so a large purge
// holds locks briefly.
const purgeBatch = 1000

// maxAcquireRetries bounds the attempts of Acquire on a deadlock or a
// serialization failure. See "Acquiring".
const maxAcquireRetries = 8

// Status values inlined into statements.
const (
	inProgress = int(idempotency.StatusInProgress)
	completed  = int(idempotency.StatusCompleted)
)

// indexSuffix names the expires_at index of a table, after the table name.
const indexSuffix = "_expires_idx"

// tableName accepts a lower case identifier that, with the index suffix, fits
// PostgreSQL's 63-byte identifier limit.
var tableName = regexp.MustCompile(fmt.Sprintf(`^[a-z_][a-z0-9_]{0,%d}$`, 62-len(indexSuffix)))

// Store is an idempotency.Store in a PostgreSQL table of db; see the package
// documentation. Its methods are safe for concurrent use.
type Store struct {
	db    *jimupgx.DB
	table string
}

var _ idempotency.Store = (*Store)(nil)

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

// Schema returns the statements that create the Store's table and its index,
// for a migration tool. See "Table".
func (s *Store) Schema() string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s (
  scope       TEXT COLLATE "C" NOT NULL CHECK (char_length(scope) <= 191),
  idem_key    TEXT COLLATE "C" NOT NULL CHECK (char_length(idem_key) <= 191),
  fingerprint TEXT COLLATE "C" NOT NULL CHECK (char_length(fingerprint) <= 128),
  status      SMALLINT     NOT NULL,
  response    BYTEA,
  owner       TEXT COLLATE "C" NOT NULL CHECK (char_length(owner) <= 191),
  attempt     INTEGER      NOT NULL,
  lease_until TIMESTAMPTZ  NOT NULL,
  created_at  TIMESTAMPTZ  NOT NULL,
  updated_at  TIMESTAMPTZ  NOT NULL,
  expires_at  TIMESTAMPTZ  NOT NULL,
  PRIMARY KEY (scope, idem_key)
);
CREATE INDEX IF NOT EXISTS %[2]s ON %[1]s (expires_at);
`, quote(s.table), quote(s.table+indexSuffix))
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

const columns = "scope, idem_key, fingerprint, status, response, owner, attempt, lease_until, created_at, updated_at, expires_at"

// Acquire implements idempotency.Store on transaction.Detach(ctx), so it
// commits outside any caller transaction while keeping ctx's values, deadline,
// and cancellation. See "Acquiring".
func (s *Store) Acquire(ctx context.Context, req idempotency.AcquireRequest) (idempotency.AcquireResult, error) {
	if req.Scope == "" {
		return idempotency.AcquireResult{}, idempotency.ErrEmptyScope
	}
	if req.Key == "" {
		return idempotency.AcquireResult{}, idempotency.ErrEmptyKey
	}
	detached := transaction.Detach(ctx)
	req.Now, req.LeaseUntil, req.ExpiresAt = micros(req.Now), micros(req.LeaseUntil), micros(req.ExpiresAt)

	var lastErr error
	for range maxAcquireRetries {
		res, err := s.acquire(detached, req)
		if err == nil {
			return res, nil
		}
		if !retryable(err) || detached.Err() != nil {
			return idempotency.AcquireResult{}, conflict(err)
		}
		lastErr = err
	}
	return idempotency.AcquireResult{}, conflict(lastErr)
}

// errRowGone means the row ON CONFLICT saw was deleted, by Release or Purge,
// before Acquire locked it: Acquire tries again.
var errRowGone = errors.New("idempotency pgx: record deleted while acquiring it")

func (s *Store) acquire(ctx context.Context, req idempotency.AcquireRequest) (idempotency.AcquireResult, error) {
	inserted, err := s.tryInsert(ctx, req)
	if err != nil || inserted != nil {
		return newLease(inserted), err
	}
	var res idempotency.AcquireResult
	err = s.db.Manager().Within(ctx, func(ctx context.Context) error {
		var err error
		res, err = s.acquireExisting(ctx, req)
		return err
	})
	return res, err
}

// tryInsert inserts a fresh in-progress record in one autocommit statement,
// and returns nil when the key exists.
func (s *Store) tryInsert(ctx context.Context, req idempotency.AcquireRequest) (*idempotency.Record, error) {
	session, err := s.db.Session(ctx)
	if err != nil {
		return nil, err
	}
	rec := idempotency.Record{
		Scope: req.Scope, Key: req.Key, Fingerprint: req.Fingerprint, Status: idempotency.StatusInProgress,
		Owner: req.Owner, Attempt: 1, LeaseUntil: req.LeaseUntil, CreatedAt: req.Now, UpdatedAt: now(),
		ExpiresAt: req.ExpiresAt,
	}
	tag, err := session.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES ($1, $2, $3, %d, NULL, $4, 1, $5, $6, $7, $8) ON CONFLICT (scope, idem_key) DO NOTHING",
		quote(s.table), columns, inProgress),
		rec.Scope, rec.Key, rec.Fingerprint, rec.Owner, rec.LeaseUntil, rec.CreatedAt, rec.UpdatedAt, rec.ExpiresAt)
	if err != nil || tag.RowsAffected() == 0 {
		return nil, err
	}
	return &rec, nil
}

// acquireExisting decides on the locked row of an existing key, in the
// transaction of ctx.
func (s *Store) acquireExisting(ctx context.Context, req idempotency.AcquireRequest) (idempotency.AcquireResult, error) {
	session, err := s.db.TxSession(ctx)
	if err != nil {
		return idempotency.AcquireResult{}, err
	}
	rows, err := session.Query(ctx, fmt.Sprintf("SELECT %s FROM %s WHERE scope = $1 AND idem_key = $2 FOR UPDATE",
		columns, quote(s.table)), req.Scope, req.Key)
	if err != nil {
		return idempotency.AcquireResult{}, err
	}
	existing, err := pgx.CollectExactlyOneRow(rows, scanRecord)
	if errors.Is(err, pgx.ErrNoRows) {
		return idempotency.AcquireResult{}, errRowGone
	}
	if err != nil {
		return idempotency.AcquireResult{}, err
	}

	// An active unexpired lease (StatusInProgress with LeaseUntil > Now)
	// must never be treated as expired even if ExpiresAt <= Now.
	leaseExpired := !req.Now.Before(existing.LeaseUntil)
	expired := !existing.ExpiresAt.IsZero() && !req.Now.Before(existing.ExpiresAt) &&
		(existing.Status == idempotency.StatusCompleted || leaseExpired)
	switch {
	case expired:
		// The record ended its retention: the key starts over.
		rec := idempotency.Record{
			Scope: req.Scope, Key: req.Key, Fingerprint: req.Fingerprint, Status: idempotency.StatusInProgress,
			Owner: req.Owner, Attempt: 1, LeaseUntil: req.LeaseUntil, CreatedAt: req.Now, UpdatedAt: now(),
			ExpiresAt: req.ExpiresAt,
		}
		_, err := session.Exec(ctx, fmt.Sprintf(
			"UPDATE %s SET fingerprint = $1, status = %d, response = NULL, owner = $2, attempt = 1, "+
				"lease_until = $3, created_at = $4, updated_at = $5, expires_at = $6 WHERE scope = $7 AND idem_key = $8",
			quote(s.table), inProgress),
			rec.Fingerprint, rec.Owner, rec.LeaseUntil, rec.CreatedAt, rec.UpdatedAt, rec.ExpiresAt, rec.Scope, rec.Key)
		return newLease(&rec), err
	case existing.Fingerprint != req.Fingerprint:
		return idempotency.AcquireResult{}, idempotency.ErrFingerprintMismatch
	case existing.Status == idempotency.StatusCompleted:
		return idempotency.AcquireResult{Outcome: idempotency.AcquireCompleted, Record: existing}, nil
	case !leaseExpired:
		return idempotency.AcquireResult{Outcome: idempotency.AcquireInProgress, Record: existing}, nil
	}

	// Expired in-progress lease with a matching fingerprint: take it over
	// with the next attempt, which fences out the previous owner.
	rec := existing
	rec.Owner, rec.Attempt, rec.LeaseUntil, rec.ExpiresAt, rec.UpdatedAt =
		req.Owner, existing.Attempt+1, req.LeaseUntil, req.ExpiresAt, now()
	_, err = session.Exec(ctx, fmt.Sprintf(
		"UPDATE %s SET owner = $1, attempt = $2, lease_until = $3, expires_at = $4, updated_at = $5 "+
			"WHERE scope = $6 AND idem_key = $7", quote(s.table)),
		rec.Owner, rec.Attempt, rec.LeaseUntil, rec.ExpiresAt, rec.UpdatedAt, rec.Scope, rec.Key)
	return newLease(&rec), err
}

// Complete implements idempotency.Store: on db.Session, it joins ctx's
// transaction when present, holding the row lock until commit or rollback,
// returns transaction.ErrForeignTransaction in another DB's, and returns
// idempotency.ErrLeaseLost when lease no longer matches an in-progress record.
func (s *Store) Complete(ctx context.Context, lease idempotency.Lease, response []byte, expiresAt time.Time) error {
	session, err := s.db.Session(ctx)
	if err != nil {
		return err
	}
	tag, err := session.Exec(ctx, fmt.Sprintf(
		"UPDATE %s SET status = %d, response = $1, expires_at = $2, updated_at = $3 "+
			"WHERE scope = $4 AND idem_key = $5 AND status = %d AND owner = $6 AND attempt = $7",
		quote(s.table), completed, inProgress),
		response, micros(expiresAt), now(), lease.Scope, lease.Key, lease.Owner, lease.Attempt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return idempotency.ErrLeaseLost
	}
	return nil
}

// Release implements idempotency.Store on transaction.Detach(ctx), like
// Acquire, and deletes an in-progress record fenced by lease.
func (s *Store) Release(ctx context.Context, lease idempotency.Lease) error {
	ctx = transaction.Detach(ctx)
	session, err := s.db.Session(ctx)
	if err != nil {
		return err
	}
	tag, err := session.Exec(ctx, fmt.Sprintf(
		"DELETE FROM %s WHERE scope = $1 AND idem_key = $2 AND status = %d AND owner = $3 AND attempt = $4",
		quote(s.table), inProgress),
		lease.Scope, lease.Key, lease.Owner, lease.Attempt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return idempotency.ErrLeaseLost
	}
	return nil
}

// Purge implements idempotency.Store on transaction.Detach(ctx), like
// Acquire, deleting expired records in batches while preserving active
// unexpired leases. A batch skips the records another transaction has
// locked, such as one whose Complete is committing.
func (s *Store) Purge(ctx context.Context, before time.Time) (int64, error) {
	ctx = transaction.Detach(ctx)
	query := fmt.Sprintf(`WITH doomed AS MATERIALIZED (
  SELECT scope, idem_key FROM %[1]s
  WHERE expires_at > $1 AND expires_at < $2 AND NOT (status = %[2]d AND lease_until >= $2)
  LIMIT %[3]d FOR UPDATE SKIP LOCKED
)
DELETE FROM %[1]s AS r USING doomed WHERE r.scope = doomed.scope AND r.idem_key = doomed.idem_key`,
		quote(s.table), inProgress, purgeBatch)
	cutoff := micros(before)
	var total int64
	for {
		session, err := s.db.Session(ctx)
		if err != nil {
			return total, err
		}
		tag, err := session.Exec(ctx, query, time.Time{}, cutoff)
		if err != nil {
			return total, err
		}
		n := tag.RowsAffected()
		total += n
		if n < purgeBatch {
			return total, nil
		}
	}
}

// retryable reports whether Acquire runs again after err. See "Acquiring".
func retryable(err error) bool {
	if errors.Is(err, errRowGone) {
		return true
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

// conflict joins transaction.ErrConflict to a conflict error that does not
// match it yet, such as one from the autocommit insert.
func conflict(err error) error {
	if err == nil || errors.Is(err, transaction.ErrConflict) {
		return err
	}
	if jimupgx.IsConflict(err) || errors.Is(err, errRowGone) {
		return errors.Join(transaction.ErrConflict, err)
	}
	return err
}

// newLease returns the AcquireNew result of rec, or the zero result for nil.
func newLease(rec *idempotency.Record) idempotency.AcquireResult {
	if rec == nil {
		return idempotency.AcquireResult{}
	}
	return idempotency.AcquireResult{
		Outcome: idempotency.AcquireNew,
		Lease:   idempotency.Lease{Scope: rec.Scope, Key: rec.Key, Owner: rec.Owner, Attempt: rec.Attempt},
		Record:  *rec,
	}
}

func scanRecord(row pgx.CollectableRow) (idempotency.Record, error) {
	var (
		r      idempotency.Record
		status uint8 // pgx refuses a SMALLINT out of its range
	)
	if err := row.Scan(&r.Scope, &r.Key, &r.Fingerprint, &status, &r.Response, &r.Owner, &r.Attempt,
		&r.LeaseUntil, &r.CreatedAt, &r.UpdatedAt, &r.ExpiresAt); err != nil {
		return idempotency.Record{}, err
	}
	r.Status = idempotency.Status(status)
	r.LeaseUntil, r.CreatedAt, r.UpdatedAt, r.ExpiresAt =
		fromTime(r.LeaseUntil), fromTime(r.CreatedAt), fromTime(r.UpdatedAt), fromTime(r.ExpiresAt)
	return r, nil
}

func now() time.Time { return micros(time.Now()) }

// micros truncates t to the microseconds TIMESTAMPTZ keeps, and drops its
// monotonic clock reading.
func micros(t time.Time) time.Time {
	return t.Truncate(time.Microsecond)
}

// fromTime returns t, or the zero time.Time for the zero instant, which
// stands for unset. See "Table".
func fromTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t
}

// quote returns name as a quoted identifier; New allows only names that
// need no escaping.
func quote(name string) string {
	return `"` + name + `"`
}
