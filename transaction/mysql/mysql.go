package mysql

import (
	"context"
	"database/sql"
	"errors"

	"github.com/go-jimu/components/transaction"
	"github.com/go-sql-driver/mysql"
)

// Executor runs a repository's statements; it matches the DBTX interface sqlc
// generates for database/sql. See "Repositories".
type Executor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

var (
	_ Executor = (*sql.DB)(nil)
	_ Executor = executor{}
)

// DB is one database: its *sql.DB and the transaction.Manager that runs
// transactions on it. See "Runtime composition". Its methods are safe for
// concurrent use.
type DB struct {
	db      *sql.DB
	manager *transaction.Manager
}

// Option configures New.
type Option func(*driver)

// WithTxOptions sets the options every transaction of the DB begins with.
// See "Isolation".
func WithTxOptions(opts sql.TxOptions) Option {
	return func(d *driver) { d.options = &opts }
}

// New returns the DB of db, a *sql.DB opened with the "mysql" driver of
// github.com/go-sql-driver/mysql. It returns ErrNilDB when db is nil.
func New(db *sql.DB, opts ...Option) (*DB, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	d := &driver{db: db}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	manager, err := transaction.NewManager(d)
	if err != nil {
		return nil, err
	}
	return &DB{db: db, manager: manager}, nil
}

// Manager returns the transaction.Manager of this database.
func (db *DB) Manager() *transaction.Manager {
	return db.manager
}

// Session returns the Executor for one repository statement: the
// transaction's when ctx is in this database's transaction, the *sql.DB when
// ctx is in none. It returns transaction.ErrForeignTransaction and
// transaction.ErrTransactionDone unwrapped. See "Repositories".
func (db *DB) Session(ctx context.Context) (Executor, error) {
	session, err := db.TxSession(ctx)
	if errors.Is(err, transaction.ErrNoTransaction) {
		return db.db, nil
	}
	return session, err
}

// TxSession is Session for a statement that must run in a transaction: it
// returns transaction.ErrNoTransaction, unwrapped, where Session would return
// the *sql.DB.
func (db *DB) TxSession(ctx context.Context) (Executor, error) {
	current, err := db.manager.Current(ctx)
	if err != nil {
		return nil, err
	}
	// The Manager was built with driver, so every Tx it holds is a *tx.
	return executor{tx: current.(*tx).tx}, nil
}

// IsConflict reports whether err is a MySQL lock wait timeout (1205) or
// deadlock (1213). See "Conflicts".
func IsConflict(err error) bool {
	mysqlErr, ok := errors.AsType[*mysql.MySQLError](err)
	if !ok {
		return false
	}
	return mysqlErr.Number == mysqlLockWaitTimeout || mysqlErr.Number == mysqlDeadlock
}

// MySQL errors this package classifies. See "Conflicts" and "Commit errors".
const (
	mysqlLockWaitTimeout      = 1205 // ER_LOCK_WAIT_TIMEOUT
	mysqlDeadlock             = 1213 // ER_LOCK_DEADLOCK
	mysqlRollbackDuringCommit = 3101 // ER_TRANSACTION_ROLLBACK_DURING_COMMIT
)

type driver struct {
	db      *sql.DB
	options *sql.TxOptions
}

func (d *driver) Begin(ctx context.Context) (transaction.Tx, error) {
	t, err := d.db.BeginTx(ctx, d.options)
	if err != nil {
		return nil, err
	}
	return &tx{ctx: ctx, tx: t}, nil
}

func (*driver) IsConflict(err error) bool {
	return IsConflict(err)
}

// RolledBack reports whether commitErr, from tx.Commit, means the
// transaction did not commit. See "Commit errors".
func (*driver) RolledBack(commitErr error) bool {
	if errors.Is(commitErr, errCommitNotSent) {
		return true
	}
	mysqlErr, ok := errors.AsType[*mysql.MySQLError](commitErr)
	if !ok {
		return false
	}
	return mysqlErr.Number == mysqlDeadlock || mysqlErr.Number == mysqlRollbackDuringCommit
}

// tx is one database/sql transaction, bound to the ctx it began with.
// database/sql rolls it back on its own once that ctx ends.
type tx struct {
	ctx context.Context
	tx  *sql.Tx
}

// Commit reports a COMMIT that database/sql refused to send as not sent:
// *sql.Tx.Commit returns the ctx's error once the ctx has ended, and
// sql.ErrTxDone once its own rollback won the race. Repositories cannot end
// the *sql.Tx, which executor hides, so these mean nothing else.
func (t *tx) Commit() error {
	err := t.tx.Commit()
	if err == nil {
		return nil
	}
	if ctxErr := t.ctx.Err(); errors.Is(err, sql.ErrTxDone) || (ctxErr != nil && errors.Is(err, ctxErr)) {
		return errors.Join(errCommitNotSent, err)
	}
	return err
}

// Rollback treats sql.ErrTxDone as done: database/sql already rolled back
// after the ctx ended.
func (t *tx) Rollback() error {
	if err := t.tx.Rollback(); !errors.Is(err, sql.ErrTxDone) {
		return err
	}
	return nil
}

// executor exposes the statement methods of a *sql.Tx and hides Commit and
// Rollback, which belong to the Manager.
type executor struct {
	tx *sql.Tx
}

func (e executor) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return e.tx.ExecContext(ctx, query, args...)
}

func (e executor) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return e.tx.PrepareContext(ctx, query)
}

func (e executor) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return e.tx.QueryContext(ctx, query, args...)
}

func (e executor) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return e.tx.QueryRowContext(ctx, query, args...)
}
