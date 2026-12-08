// Package pgx adapts github.com/jackc/pgx/v5 to
// github.com/go-jimu/components/transaction for PostgreSQL: it runs the
// transactions of one database and gives repositories the Executor of the
// transaction their ctx is in. The transaction rules, errors, and hooks are
// those of package transaction; read its documentation first.
//
// Import it under another name, such as jimupgx, next to jackc/pgx itself.
//
// # Runtime composition
//
// Runtime composition builds one DB per database and hands it out twice:
//
//  1. pool, err := pgxpool.New(ctx, dsn) opens the connection pool of one
//     database.
//  2. db, err := jimupgx.New(pool) wraps it and builds its
//     transaction.Manager.
//  3. db.Manager() goes to application code as a transaction.Transactor.
//  4. db goes to the repository adapters of that database.
//
// Another database gets its own pool and DB; rule 5 of the transaction
// package's "Running a use case" applies between them.
//
// # Repositories
//
// A repository calls Session for each statement and runs that one statement
// on the returned Executor, with the same ctx:
//
//	func (r *userRepository) Save(ctx context.Context, user *domain.User) error {
//		session, err := r.db.Session(ctx)
//		if err != nil {
//			return err
//		}
//		_, err = session.Exec(ctx, "INSERT INTO users (id, name) VALUES ($1, $2)", user.ID, user.Name)
//		return err
//	}
//
// Inside Within, Session returns the transaction's Executor; outside, the
// pool, on which each statement autocommits. A repository built on sqlc
// passes the Executor to the generated New: queries.New(session). A statement
// that must commit with the business data, such as an outbox record, uses
// TxSession, which returns transaction.ErrNoTransaction outside a
// transaction.
//
// The Manager commits and rolls back; repositories run statements only. A
// repository that runs COMMIT or ROLLBACK through its Executor ends the
// transaction early, and its later statements autocommit: Session returns
// ErrSessionEnded from then on, and Within's error matches it, with
// transaction.ErrOutcomeUnknown when fn returned nil. COMMIT AND CHAIN goes
// undetected.
//
// # Failed statements
//
// PostgreSQL aborts the whole transaction when one of its statements fails:
// every later statement fails with SQLSTATE 25P02 until the transaction ends.
// Return a failed statement's error from fn. For an insert that may hit a
// unique key, use INSERT ... ON CONFLICT DO NOTHING and read the affected
// rows. A swallowed error surfaces at COMMIT as pgx.ErrTxCommitRollback; see
// "Commit errors".
//
// # Conflicts
//
// The DB classifies SQLSTATE 40001 (serialization_failure), 40P01
// (deadlock_detected), and 55P03 (lock_not_available, from lock_timeout and
// NOWAIT) as conflicts. PostgreSQL rolls the whole transaction back on each,
// at a statement or at COMMIT.
//
// # Commit errors
//
// The DB reports a failed COMMIT as rolled back, so Within returns it as fn's
// own error rather than transaction.ErrOutcomeUnknown, in three cases:
//
//   - the server answered COMMIT with a rollback (pgx.ErrTxCommitRollback),
//     as after a swallowed statement error;
//   - the server answered COMMIT with an error of severity ERROR, such as a
//     failed deferred constraint, or 40001, a conflict;
//   - COMMIT was never sent (pgconn.SafeToRetry) on a connection still open,
//     as when the ctx of Within ended before it.
//
// Any other COMMIT error leaves the outcome unknown. That includes a FATAL
// one, which a server terminated while waiting for synchronous replication
// sends after committing locally; SQLSTATE 40003 and class 08, which servers
// and proxies speaking the PostgreSQL protocol send for a commit that may
// have landed; and COMMIT on a connection that closed earlier, through which
// a repository may have committed.
//
// # Isolation
//
// Transactions begin with the zero pgx.TxOptions, the server's default
// isolation level; WithTxOptions sets others for every transaction of the
// DB. Under pgx.Serializable, PostgreSQL may report a serialization anomaly
// as a constraint error, such as 23505, which Within returns as is.
//
// A use case that needs another isolation level than the rest gets a second
// DB on the same pool and repositories built on that DB: a repository of the
// first DB returns transaction.ErrForeignTransaction in the second DB's
// transactions.
//
// # Context
//
// COMMIT runs on the ctx passed to Within; see "Commit errors" for that ctx
// ending. ROLLBACK runs on a ctx that keeps its values and ignores its
// cancellation, for at most five seconds, so a use case cancelled between
// statements returns its connection to the pool idle. A cancellation that
// interrupts a statement makes pgx close the connection instead: the server
// rolls back, and Within returns fn's error joined with the failed ROLLBACK.
package pgx
