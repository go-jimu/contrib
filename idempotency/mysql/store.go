package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/go-jimu/components/idempotency"
	"github.com/go-jimu/components/transaction"
	jimumysql "github.com/go-jimu/contrib/transaction/mysql"
	mysqldriver "github.com/go-sql-driver/mysql"
)

// DefaultTable is the table a Store uses without WithTable.
const DefaultTable = "idempotency_records"

// purgeBatch bounds the rows one Purge statement deletes, so a large purge
// holds locks briefly.
const purgeBatch = 1000

// Character lengths of the key columns.
const (
	keyLength         = 191
	fingerprintLength = 128
)

const (
	maxAcquireRetries = 8
	mysqlErrDupEntry  = 1062
	mysqlErrDeadlock  = 1213
)

var tableName = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)

// Store is an idempotency.Store in a MySQL table of db. Its methods are safe
// for concurrent use.
type Store struct {
	db    *jimumysql.DB
	table string
}

var _ idempotency.Store = (*Store)(nil)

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
  scope       VARCHAR(191) NOT NULL,
  idem_key    VARCHAR(191) NOT NULL,
  fingerprint VARCHAR(128) NOT NULL,
  status      TINYINT      NOT NULL,
  response    LONGBLOB,
  owner       VARCHAR(191) NOT NULL,
  attempt     INT          NOT NULL,
  lease_until BIGINT       NOT NULL,
  created_at  BIGINT       NOT NULL,
  updated_at  BIGINT       NOT NULL,
  expires_at  BIGINT       NOT NULL,
  PRIMARY KEY (scope, idem_key),
  KEY idx_expires_at (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`, s.table)
}

// CreateTable creates the Store's table when it does not exist.
func (s *Store) CreateTable(ctx context.Context) error {
	session, err := s.db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.ExecContext(ctx, s.Schema())
	return err
}

// row is a record as the table stores it.
type row struct {
	Scope       string
	Key         string
	Fingerprint string
	Status      uint8
	Response    []byte
	Owner       string
	Attempt     int
	LeaseUntil  int64
	CreatedAt   int64
	UpdatedAt   int64
	ExpiresAt   int64
}

const columns = "scope, idem_key, fingerprint, status, response, owner, attempt, lease_until, created_at, updated_at, expires_at"

// scanRow scans a row selected with columns, in their order; found is false
// when the query matched none.
func scanRow(r *sql.Row) (existing row, found bool, err error) {
	err = r.Scan(
		&existing.Scope, &existing.Key, &existing.Fingerprint, &existing.Status, &existing.Response,
		&existing.Owner, &existing.Attempt, &existing.LeaseUntil, &existing.CreatedAt, &existing.UpdatedAt,
		&existing.ExpiresAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return row{}, false, nil
	}
	if err != nil {
		return row{}, false, err
	}
	return existing, true, nil
}

// Acquire implements idempotency.Store. See "Transactions" and "Acquiring".
func (s *Store) Acquire(ctx context.Context, req idempotency.AcquireRequest) (idempotency.AcquireResult, error) {
	if req.Scope == "" {
		return idempotency.AcquireResult{}, idempotency.ErrEmptyScope
	}
	if req.Key == "" {
		return idempotency.AcquireResult{}, idempotency.ErrEmptyKey
	}
	for _, field := range []struct {
		column, value string
		limit         int
	}{
		{"scope", req.Scope, keyLength},
		{"key", req.Key, keyLength},
		{"owner", req.Owner, keyLength},
		{"fingerprint", req.Fingerprint, fingerprintLength},
	} {
		if err := checkKey(field.column, field.value, field.limit); err != nil {
			return idempotency.AcquireResult{}, err
		}
	}

	detached := transaction.Detach(ctx)

	nowUs := micros(req.Now)
	leaseUntilUs := micros(req.LeaseUntil)
	expiresAtUs := micros(req.ExpiresAt)

	for range maxAcquireRetries {
		// Step 1: autocommit INSERT. See "Acquiring".
		inserted, insertedRow, err := s.tryInsert(detached, req, nowUs, leaseUntilUs, expiresAtUs)
		if err != nil {
			if isMySQLDeadlock(err) && detached.Err() == nil {
				continue
			}
			if jimumysql.IsConflict(err) && !errors.Is(err, transaction.ErrConflict) {
				return idempotency.AcquireResult{}, errors.Join(transaction.ErrConflict, err)
			}
			return idempotency.AcquireResult{}, err
		}
		if inserted {
			rec := fromRow(insertedRow)
			return idempotency.AcquireResult{
				Outcome: idempotency.AcquireNew,
				Lease: idempotency.Lease{
					Scope:   rec.Scope,
					Key:     rec.Key,
					Owner:   rec.Owner,
					Attempt: rec.Attempt,
				},
				Record: rec,
			}, nil
		}

		// Step 2: row exists. Lock the primary key record in a dedicated short
		// transaction and evaluate state transitions.
		res, retryAcquire, err := s.acquireExisting(detached, req, nowUs, leaseUntilUs, expiresAtUs)
		if err != nil {
			if isMySQLDeadlock(err) && detached.Err() == nil {
				continue
			}
			return idempotency.AcquireResult{}, err
		}
		if retryAcquire {
			continue
		}
		return res, nil
	}
	return idempotency.AcquireResult{}, transaction.ErrConflict
}

func (s *Store) tryInsert(ctx context.Context, req idempotency.AcquireRequest, nowUs, leaseUntilUs, expiresAtUs int64) (bool, row, error) {
	session, err := s.db.Session(ctx)
	if err != nil {
		return false, row{}, err
	}
	updatedUs := now()
	query := fmt.Sprintf(
		"INSERT INTO `%s` (%s) VALUES (?, ?, ?, ?, NULL, ?, 1, ?, ?, ?, ?)",
		s.table, columns,
	)
	if _, err := session.ExecContext(
		ctx, query,
		req.Scope, req.Key, req.Fingerprint, int(idempotency.StatusInProgress),
		req.Owner, leaseUntilUs, nowUs, updatedUs, expiresAtUs,
	); err != nil {
		if isMySQLDuplicate(err) {
			return false, row{}, nil
		}
		return false, row{}, err
	}
	return true, row{
		Scope:       req.Scope,
		Key:         req.Key,
		Fingerprint: req.Fingerprint,
		Status:      uint8(idempotency.StatusInProgress),
		Owner:       req.Owner,
		Attempt:     1,
		LeaseUntil:  leaseUntilUs,
		CreatedAt:   nowUs,
		UpdatedAt:   updatedUs,
		ExpiresAt:   expiresAtUs,
	}, nil
}

func (s *Store) acquireExisting(
	ctx context.Context,
	req idempotency.AcquireRequest,
	nowUs, leaseUntilUs, expiresAtUs int64,
) (res idempotency.AcquireResult, retryAcquire bool, err error) {
	err = s.db.Manager().Within(ctx, func(txCtx context.Context) error {
		session, err := s.db.TxSession(txCtx)
		if err != nil {
			return err
		}
		existing, found, err := scanRow(session.QueryRowContext(
			txCtx,
			fmt.Sprintf("SELECT %s FROM `%s` WHERE scope = ? AND idem_key = ? FOR UPDATE", columns, s.table),
			req.Scope, req.Key,
		))
		if err != nil {
			return err
		}
		if !found {
			// Deleted by Release or Purge between tryInsert and FOR UPDATE.
			retryAcquire = true
			return nil
		}

		// An active unexpired lease (StatusInProgress with LeaseUntil > Now)
		// must never be treated as expired even if ExpiresAt <= Now.
		status := idempotency.Status(existing.Status)
		expired := existing.ExpiresAt != 0 && nowUs >= existing.ExpiresAt &&
			(status == idempotency.StatusCompleted || nowUs >= existing.LeaseUntil)
		if expired {
			updatedUs := now()
			query := fmt.Sprintf(
				"UPDATE `%s` SET fingerprint = ?, status = ?, response = NULL, owner = ?, attempt = 1, "+
					"lease_until = ?, created_at = ?, updated_at = ?, expires_at = ? WHERE scope = ? AND idem_key = ?",
				s.table,
			)
			if _, err := session.ExecContext(
				txCtx, query,
				req.Fingerprint, int(idempotency.StatusInProgress), req.Owner,
				leaseUntilUs, nowUs, updatedUs, expiresAtUs, req.Scope, req.Key,
			); err != nil {
				return err
			}
			rec := idempotency.Record{
				Scope:       req.Scope,
				Key:         req.Key,
				Fingerprint: req.Fingerprint,
				Status:      idempotency.StatusInProgress,
				Owner:       req.Owner,
				Attempt:     1,
				LeaseUntil:  fromMicros(leaseUntilUs),
				CreatedAt:   fromMicros(nowUs),
				UpdatedAt:   fromMicros(updatedUs),
				ExpiresAt:   fromMicros(expiresAtUs),
			}
			res = idempotency.AcquireResult{
				Outcome: idempotency.AcquireNew,
				Lease: idempotency.Lease{
					Scope:   rec.Scope,
					Key:     rec.Key,
					Owner:   rec.Owner,
					Attempt: 1,
				},
				Record: rec,
			}
			return nil
		}

		if existing.Fingerprint != req.Fingerprint {
			return idempotency.ErrFingerprintMismatch
		}
		if status == idempotency.StatusCompleted {
			res = idempotency.AcquireResult{
				Outcome: idempotency.AcquireCompleted,
				Record:  fromRow(existing),
			}
			return nil
		}
		if nowUs < existing.LeaseUntil {
			res = idempotency.AcquireResult{
				Outcome: idempotency.AcquireInProgress,
				Record:  fromRow(existing),
			}
			return nil
		}

		// Expired in-progress lease with matching fingerprint: reclaim with Attempt+1.
		nextAttempt := existing.Attempt + 1
		updatedUs := now()
		query := fmt.Sprintf(
			"UPDATE `%s` SET owner = ?, attempt = ?, lease_until = ?, expires_at = ?, updated_at = ? "+
				"WHERE scope = ? AND idem_key = ?",
			s.table,
		)
		if _, err := session.ExecContext(
			txCtx, query,
			req.Owner, nextAttempt, leaseUntilUs, expiresAtUs, updatedUs, req.Scope, req.Key,
		); err != nil {
			return err
		}
		existing.Owner = req.Owner
		existing.Attempt = nextAttempt
		existing.LeaseUntil = leaseUntilUs
		existing.ExpiresAt = expiresAtUs
		existing.UpdatedAt = updatedUs
		rec := fromRow(existing)
		res = idempotency.AcquireResult{
			Outcome: idempotency.AcquireNew,
			Lease: idempotency.Lease{
				Scope:   rec.Scope,
				Key:     rec.Key,
				Owner:   rec.Owner,
				Attempt: rec.Attempt,
			},
			Record: rec,
		}
		return nil
	})
	return res, retryAcquire, err
}

// Complete implements idempotency.Store in ctx's transaction when there is
// one. See "Acquiring".
func (s *Store) Complete(ctx context.Context, lease idempotency.Lease, response []byte, expiresAt time.Time) error {
	session, err := s.db.Session(ctx)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(
		"UPDATE `%s` SET status = ?, response = ?, expires_at = ?, updated_at = ? "+
			"WHERE scope = ? AND idem_key = ? AND status = ? AND owner = ? AND attempt = ?",
		s.table,
	)
	result, err := session.ExecContext(
		ctx, query,
		int(idempotency.StatusCompleted), response, micros(expiresAt), now(),
		lease.Scope, lease.Key, int(idempotency.StatusInProgress), lease.Owner, lease.Attempt,
	)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return idempotency.ErrLeaseLost
	}
	return nil
}

// Release implements idempotency.Store. See "Transactions".
func (s *Store) Release(ctx context.Context, lease idempotency.Lease) error {
	detached := transaction.Detach(ctx)
	session, err := s.db.Session(detached)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(
		"DELETE FROM `%s` WHERE scope = ? AND idem_key = ? AND status = ? AND owner = ? AND attempt = ?",
		s.table,
	)
	result, err := session.ExecContext(
		detached, query,
		lease.Scope, lease.Key, int(idempotency.StatusInProgress), lease.Owner, lease.Attempt,
	)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return idempotency.ErrLeaseLost
	}
	return nil
}

// Purge implements idempotency.Store in batches. See "Transactions".
func (s *Store) Purge(ctx context.Context, before time.Time) (int64, error) {
	detached := transaction.Detach(ctx)
	query := fmt.Sprintf(
		"DELETE FROM `%s` WHERE expires_at <> 0 AND expires_at < ? "+
			"AND NOT (status = ? AND lease_until >= ?) LIMIT %d",
		s.table, purgeBatch,
	)
	cutoff := micros(before)
	var total int64
	for {
		session, err := s.db.Session(detached)
		if err != nil {
			return total, err
		}
		result, err := session.ExecContext(detached, query, cutoff, int(idempotency.StatusInProgress), cutoff)
		if err != nil {
			return total, err
		}
		n, err := result.RowsAffected()
		total += n
		if err != nil || n < purgeBatch {
			return total, err
		}
	}
}

func isMySQLDuplicate(err error) bool {
	mysqlErr, ok := errors.AsType[*mysqldriver.MySQLError](err)
	return ok && mysqlErr.Number == mysqlErrDupEntry
}

func isMySQLDeadlock(err error) bool {
	mysqlErr, ok := errors.AsType[*mysqldriver.MySQLError](err)
	return ok && mysqlErr.Number == mysqlErrDeadlock
}

func fromRow(r row) idempotency.Record {
	return idempotency.Record{
		Scope:       r.Scope,
		Key:         r.Key,
		Fingerprint: r.Fingerprint,
		Status:      idempotency.Status(r.Status),
		Response:    append([]byte(nil), r.Response...),
		Owner:       r.Owner,
		Attempt:     r.Attempt,
		LeaseUntil:  fromMicros(r.LeaseUntil),
		CreatedAt:   fromMicros(r.CreatedAt),
		UpdatedAt:   fromMicros(r.UpdatedAt),
		ExpiresAt:   fromMicros(r.ExpiresAt),
	}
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
