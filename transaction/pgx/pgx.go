package pgx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-jimu/components/transaction"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SQLSTATE codes IsConflict reports as conflicts. See "Conflicts".
const (
	sqlStateSerializationFailure = "40001"
	sqlStateDeadlockDetected     = "40P01"
	sqlStateLockNotAvailable     = "55P03"
)

// SQLSTATE values a COMMIT error may carry when the commit may have taken
// effect, on servers that speak the PostgreSQL protocol. See "Commit errors".
const (
	sqlStateAmbiguousResult = "40003"
	sqlStateClassConnection = "08"
)

// rollbackTimeout bounds ROLLBACK. See "Context".
const rollbackTimeout = 5 * time.Second

// Executor runs a repository's statements; it matches the DBTX interface sqlc
// generates for pgx/v5. See "Repositories".
type Executor interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
	CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error)
}

var (
	_ Executor = (*pgxpool.Pool)(nil)
	_ Executor = (pgx.Tx)(nil)
)

// DB is one database: its pool and the transaction.Manager that runs
// transactions on it. See "Runtime composition". Its methods are safe for
// concurrent use.
type DB struct {
	pool    *pgxpool.Pool
	manager *transaction.Manager
}

// Option configures New.
type Option func(*driver)

// WithTxOptions sets the options every transaction of the DB begins with.
// See "Isolation".
func WithTxOptions(opts pgx.TxOptions) Option {
	return func(d *driver) { d.options = opts }
}

// New returns the DB of pool. It returns ErrNilPool when pool is nil.
func New(pool *pgxpool.Pool, opts ...Option) (*DB, error) {
	if pool == nil {
		return nil, ErrNilPool
	}
	d := &driver{pool: pool}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	manager, err := transaction.NewManager(d)
	if err != nil {
		return nil, err
	}
	return &DB{pool: pool, manager: manager}, nil
}

// Manager returns the transaction.Manager of this database.
func (db *DB) Manager() *transaction.Manager {
	return db.manager
}

// Session returns the Executor for one repository statement: the
// transaction's when ctx is in this database's transaction, the pool when ctx
// is in none. It returns transaction.ErrForeignTransaction and
// transaction.ErrTransactionDone unwrapped, the latter joined with
// ErrSessionEnded after a repository ended the transaction. See
// "Repositories".
func (db *DB) Session(ctx context.Context) (Executor, error) {
	session, err := db.TxSession(ctx)
	if errors.Is(err, transaction.ErrNoTransaction) {
		return db.pool, nil
	}
	return session, err
}

// TxSession is Session for a statement that must run in a transaction: it
// returns transaction.ErrNoTransaction, unwrapped, where Session would return
// the pool.
func (db *DB) TxSession(ctx context.Context) (Executor, error) {
	current, err := db.manager.Current(ctx)
	if err != nil {
		return nil, err
	}
	// The Manager was built with driver, so every Tx it holds is a *tx.
	t := current.(*tx)
	if t.ended() {
		return nil, fmt.Errorf("%w: %w", transaction.ErrTransactionDone, ErrSessionEnded)
	}
	return t.executor, nil
}

// IsConflict reports whether err carries a SQLSTATE the DB classifies as a
// conflict. See "Conflicts".
func IsConflict(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return false
	}
	switch pgErr.Code {
	case sqlStateSerializationFailure, sqlStateDeadlockDetected, sqlStateLockNotAvailable:
		return true
	default:
		return false
	}
}

type driver struct {
	pool    *pgxpool.Pool
	options pgx.TxOptions
}

func (d *driver) Begin(ctx context.Context) (transaction.Tx, error) {
	t, err := d.pool.BeginTx(ctx, d.options)
	if err != nil {
		return nil, err
	}
	return &tx{ctx: ctx, tx: t, executor: executor{tx: t}}, nil
}

func (*driver) IsConflict(err error) bool {
	return IsConflict(err)
}

// RolledBack reports whether commitErr, from tx.Commit, means the
// transaction did not commit. See "Commit errors".
func (*driver) RolledBack(commitErr error) bool {
	if errors.Is(commitErr, errClosedBeforeCommit) {
		return false
	}
	if errors.Is(commitErr, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(commitErr) {
		return true
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](commitErr)
	if !ok || pgErr.Code == sqlStateAmbiguousResult || strings.HasPrefix(pgErr.Code, sqlStateClassConnection) {
		return false
	}
	severity := pgErr.SeverityUnlocalized
	if severity == "" {
		severity = pgErr.Severity
	}
	return severity == "ERROR"
}

// tx is one pgx transaction, bound to the ctx it began with. See "Context".
type tx struct {
	ctx      context.Context
	tx       pgx.Tx
	executor executor
}

// ended reports whether the server is outside a transaction block on the
// transaction's open connection: a repository ran COMMIT or ROLLBACK itself.
// A closed connection keeps its last status; see Commit.
func (t *tx) ended() bool {
	conn := t.tx.Conn().PgConn()
	return !conn.IsClosed() && conn.TxStatus() == 'I'
}

// Commit reports COMMIT on a connection that closed earlier as unknown: a
// repository may have committed through it before it closed.
func (t *tx) Commit() error {
	if t.ended() {
		_ = t.rollback()
		return ErrSessionEnded
	}
	closed := t.tx.Conn().PgConn().IsClosed()
	err := t.tx.Commit(t.ctx) // releases the pool connection, closed or not
	if err != nil && closed {
		return fmt.Errorf("%w: %w", errClosedBeforeCommit, err)
	}
	return err
}

func (t *tx) Rollback() error {
	if t.ended() {
		_ = t.rollback()
		return ErrSessionEnded
	}
	return t.rollback()
}

// rollback ends the transaction even after the ctx passed to Within ended.
// ROLLBACK outside a transaction block only draws a server warning.
func (t *tx) rollback() error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.ctx), rollbackTimeout)
	defer cancel()
	return t.tx.Rollback(ctx)
}

// executor exposes the statement methods of a pgx.Tx and hides Commit,
// Rollback, and Begin, which belong to the Manager.
type executor struct {
	tx pgx.Tx
}

func (e executor) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return e.tx.Exec(ctx, sql, args...)
}

func (e executor) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return e.tx.Query(ctx, sql, args...)
}

func (e executor) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return e.tx.QueryRow(ctx, sql, args...)
}

func (e executor) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return e.tx.SendBatch(ctx, batch)
}

func (e executor) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error) {
	return e.tx.CopyFrom(ctx, table, columns, rows)
}
