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
// connection pool, on which each statement autocommits. Executor matches the
// DBTX interface sqlc generates for pgx/v5, so a repository built on sqlc
// passes it to the generated New: queries.New(session).
//
// The transaction's Executor runs statements only; the Manager commits and
// rolls back, so repositories run no transaction control statements. A
// repository that ends the transaction itself, by running COMMIT or ROLLBACK
// through its Executor, ends it early: Session returns ErrSessionEnded for
// later statements, and Within returns an error matching ErrSessionEnded, and
// transaction.ErrOutcomeUnknown when fn returned nil. Treat it as an unknown
// outcome: statements run after the transaction ended autocommitted. COMMIT
// AND CHAIN leaves the connection in a new transaction, so the DB cannot
// tell, and the statements before it commit whatever Within returns.
//
// A statement that must not run outside a transaction, such as an outbox
// record that must commit with the business data, uses TxSession instead: it
// returns transaction.ErrNoTransaction where Session would return the pool.
//
// The transaction package's "Repositories" section covers the rest: the
// errors Session passes through, and WithinOrJoin for a write that must be
// atomic on its own.
//
// # Failed statements
//
// PostgreSQL aborts the whole transaction when one of its statements fails:
// every later statement fails with SQLSTATE 25P02 (in_failed_sql_transaction)
// until the transaction ends. Return the error of a failed statement from fn,
// so Within rolls back. To try a statement that may fail, such as an insert
// that may hit a unique key, write it so it cannot fail, such as INSERT ...
// ON CONFLICT DO NOTHING, and read the affected rows.
//
// When fn swallows such an error and returns nil, the server answers COMMIT
// with a rollback, and Within returns an error matching
// pgx.ErrTxCommitRollback, as it returns fn's own error: the transaction
// rolled back, and the bug is in fn.
//
// # Conflicts
//
// The DB classifies SQLSTATE 40001 (serialization_failure), 40P01
// (deadlock_detected), and 55P03 (lock_not_available, which lock_timeout and
// NOWAIT raise) as conflicts; see the transaction package's "Conflict and
// unknown outcome". PostgreSQL rolls the whole transaction back on each of
// them, at a statement or at COMMIT, so running fn again may succeed.
//
// # Commit errors
//
// The DB reports a failed COMMIT as rolled back, which keeps Within from
// returning transaction.ErrOutcomeUnknown (see "Conflict and unknown
// outcome" in package transaction), in three cases:
//
//   - the server answered COMMIT with a rollback (pgx.ErrTxCommitRollback);
//   - the server answered COMMIT with an error of severity ERROR, such as a
//     deferred constraint that fails, or 40001, which Within then returns as
//     transaction.ErrConflict;
//   - COMMIT was never sent (pgconn.SafeToRetry), such as when the ctx of
//     Within ended before it.
//
// Every other COMMIT error leaves the outcome unknown: a network error or a
// timeout, and a FATAL error, which a server that terminates the connection
// while waiting for synchronous replication sends after committing locally.
//
// # Isolation
//
// Transactions begin with the zero pgx.TxOptions by default: the server's
// default isolation level, READ COMMITTED unless configured otherwise.
// WithTxOptions sets other options for every transaction of the DB. Under
// pgx.Serializable, PostgreSQL makes concurrent transactions behave as if
// they ran one at a time, and fails a transaction that would break that,
// mostly with SQLSTATE 40001, which Within returns as
// transaction.ErrConflict: the caller runs fn again. It may report the same
// anomaly as the error a constraint raises, such as 23505
// (unique_violation), which Within returns as is.
//
// A use case that needs another isolation level than the rest gets a second
// DB on the same pool, with its own Manager, and repositories built on that
// second DB: a repository of the first DB returns
// transaction.ErrForeignTransaction inside the second DB's transactions.
//
// # Context
//
// The transaction is bound to the ctx passed to Within: COMMIT runs on that
// ctx, so when the ctx ends before COMMIT, COMMIT is never sent, the
// connection closes, the server rolls back, and Within returns an error
// matching the ctx's error, as it returns fn's own error. When the ctx ends
// while COMMIT is in flight, Within reports transaction.ErrOutcomeUnknown.
// Statements run on the ctx each repository passes, normally one derived
// from it.
//
// ROLLBACK runs on a ctx that keeps the values of that ctx and ignores its
// cancellation, for at most five seconds, so a use case cancelled between
// statements still returns its connection to the pool idle. A cancellation
// that interrupts a statement makes pgx close the connection instead: the
// server rolls back, and Within returns fn's error joined with the failed
// ROLLBACK.
package pgx
