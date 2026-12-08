package pgx

import (
	"context"
	"errors"
	"fmt"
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

// rollbackTimeout bounds the ROLLBACK the Manager asks for, which runs on a
// ctx that ignores the cancellation of the ctx passed to Within. See
// "Context".
const rollbackTimeout = 5 * time.Second

// Executor runs the statements of one repository call: the transaction's, or
// the connection pool's outside a transaction. *pgxpool.Pool and pgx.Tx both
// implement it, and its methods match the DBTX interface sqlc generates for
// pgx/v5, so generated queries take it as is. See "Repositories".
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

// DB is one database for go-jimu: the pgx connection pool and the
// transaction.Manager that runs transactions on it. See "Runtime
// composition". Its methods are safe for concurrent use.
type DB struct {
	pool    *pgxpool.Pool
	manager *transaction.Manager
}

// Option configures New.
type Option func(*driver)

// WithTxOptions sets the options every transaction of the DB begins with,
// such as pgx.TxOptions{IsoLevel: pgx.Serializable}. The default is the
// zero pgx.TxOptions: the server's default isolation level, READ COMMITTED
// unless configured otherwise. See "Isolation".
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

// Manager returns the transaction.Manager of this database. See "Runtime
// composition".
func (db *DB) Manager() *transaction.Manager {
	return db.manager
}

// Session returns the Executor for one repository statement. See
// "Repositories". It returns:
//   - the transaction's Executor when ctx is in this database's transaction;
//   - the connection pool when ctx is in no transaction;
//   - transaction.ErrForeignTransaction or transaction.ErrTransactionDone,
//     unwrapped, for a ctx in another database's transaction or in an ended
//     one;
//   - an error matching transaction.ErrTransactionDone and ErrSessionEnded
//     when a repository has ended the transaction itself.
func (db *DB) Session(ctx context.Context) (Executor, error) {
	session, err := db.TxSession(ctx)
	if errors.Is(err, transaction.ErrNoTransaction) {
		return db.pool, nil
	}
	return session, err
}

// TxSession returns the transaction's Executor, for a statement that must run
// inside a transaction, such as an outbox Store's insert. See "Repositories".
// It returns the errors of Session, and transaction.ErrNoTransaction,
// unwrapped, when ctx is in no transaction.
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

// IsConflict reports whether err carries one of the SQLSTATE codes 40001
// (serialization_failure), 40P01 (deadlock_detected), or 55P03
// (lock_not_available). See "Conflicts".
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
	if errors.Is(commitErr, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(commitErr) {
		return true
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](commitErr)
	if !ok {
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
// A closed connection keeps its last status; its transaction never commits.
func (t *tx) ended() bool {
	conn := t.tx.Conn().PgConn()
	return !conn.IsClosed() && conn.TxStatus() == 'I'
}

func (t *tx) Commit() error {
	if t.ended() {
		_ = t.rollback()
		return ErrSessionEnded
	}
	return t.tx.Commit(t.ctx)
}

func (t *tx) Rollback() error {
	if t.ended() {
		_ = t.rollback()
		return ErrSessionEnded
	}
	return t.rollback()
}

// rollback ends the transaction even when the ctx passed to Within has
// ended, so the connection goes back to the pool idle; ROLLBACK outside a
// transaction block only draws a server warning.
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
