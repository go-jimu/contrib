package xorm

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-jimu/components/transaction"
	"github.com/go-sql-driver/mysql"
	xormio "xorm.io/xorm"
)

// DB is one database for go-jimu: the xorm engine and the
// transaction.Manager that runs transactions on it. See "Runtime
// composition". Its methods are safe for concurrent use.
type DB struct {
	engine  *xormio.Engine
	manager *transaction.Manager
}

// New returns the DB of engine. It returns ErrNilEngine when engine is nil.
func New(engine *xormio.Engine) (*DB, error) {
	if engine == nil {
		return nil, ErrNilEngine
	}
	manager, err := transaction.NewManager(&driver{engine: engine})
	if err != nil {
		return nil, err
	}
	return &DB{engine: engine, manager: manager}, nil
}

// Manager returns the transaction.Manager of this database. See "Runtime
// composition".
func (db *DB) Manager() *transaction.Manager {
	return db.manager
}

// Session returns the session for one repository statement. See
// "Repositories". It returns:
//   - the transaction's session when ctx is in this database's transaction;
//   - a pool session when ctx is in no transaction;
//   - transaction.ErrForeignTransaction or transaction.ErrTransactionDone,
//     unwrapped, for a ctx in another database's transaction or in an ended
//     one;
//   - an error matching transaction.ErrTransactionDone and ErrSessionEnded
//     when a repository has ended the transaction's session itself.
func (db *DB) Session(ctx context.Context) (*xormio.Session, error) {
	session, err := db.TxSession(ctx)
	if errors.Is(err, transaction.ErrNoTransaction) {
		return db.engine.Context(ctx), nil
	}
	return session, err
}

// TxSession returns the transaction's session, for a statement that must run
// inside a transaction, such as an outbox Store's insert. See "Repositories".
// It returns the errors of Session, and transaction.ErrNoTransaction,
// unwrapped, when ctx is in no transaction.
func (db *DB) TxSession(ctx context.Context) (*xormio.Session, error) {
	current, err := db.manager.Current(ctx)
	if err != nil {
		return nil, err
	}
	// The Manager was built with driver, so every Tx it holds is a *tx.
	session := current.(*tx).session
	if !session.IsInTx() {
		return nil, fmt.Errorf("%w: %w", transaction.ErrTransactionDone, ErrSessionEnded)
	}
	return session.Context(ctx), nil
}

// IsMySQLConflict reports whether err is a MySQL lock wait timeout (1205) or
// deadlock (1213). See "Conflicts".
func IsMySQLConflict(err error) bool {
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	return mysqlErr.Number == 1205 || mysqlErr.Number == 1213
}

type driver struct {
	engine *xormio.Engine
}

func (d *driver) Begin(ctx context.Context) (transaction.Tx, error) {
	session := d.engine.NewSession().Context(ctx)
	if err := session.Begin(); err != nil {
		_ = session.Close()
		return nil, err
	}
	return &tx{ctx: ctx, session: session}, nil
}

func (*driver) IsConflict(err error) bool {
	return IsMySQLConflict(err)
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

// MySQL error numbers whose answer to COMMIT means the server rolled the
// whole transaction back.
const (
	// mysqlDeadlock is ER_LOCK_DEADLOCK, which Galera clusters also return
	// for a transaction that loses certification at COMMIT.
	mysqlDeadlock = 1213
	// mysqlRollbackDuringCommit is ER_TRANSACTION_ROLLBACK_DURING_COMMIT,
	// which Group Replication returns for a transaction that loses
	// certification at COMMIT.
	mysqlRollbackDuringCommit = 3101
)

// tx is one xorm transaction, bound to the ctx it began with. Commit and
// Rollback close the session after ending the transaction; a Close error only
// concerns statement caches.
type tx struct {
	ctx     context.Context
	session *xormio.Session
}

// Commit sends COMMIT only while the ctx is live: once it has ended,
// database/sql rolls the transaction back on its own, and its Commit reports
// that as an error that cannot tell the rollback from other failures.
func (t *tx) Commit() error {
	defer func() { _ = t.session.Close() }()
	if !t.session.IsInTx() {
		return ErrSessionEnded
	}
	if err := t.ctx.Err(); err != nil {
		_ = t.session.Rollback()
		return fmt.Errorf("%w: %w", errCommitNotSent, err)
	}
	return t.session.Commit()
}

func (t *tx) Rollback() error {
	defer func() { _ = t.session.Close() }()
	if !t.session.IsInTx() {
		return ErrSessionEnded
	}
	return t.session.Rollback()
}
