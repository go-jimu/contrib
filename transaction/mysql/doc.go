// Package mysql adapts database/sql, with the MySQL driver of
// github.com/go-sql-driver/mysql, to github.com/go-jimu/components/transaction:
// it runs the transactions of one database and gives repositories the Executor
// of the transaction their ctx is in. The transaction rules, errors, and hooks
// are those of package transaction; read its documentation first.
//
// Repositories choose their own SQL layer on top of the Executor: plain
// database/sql, code sqlc generates, or any library that runs statements on
// the four methods of Executor.
//
// Import it under another name, such as jimumysql, next to
// github.com/go-sql-driver/mysql itself.
//
// # Runtime composition
//
// Runtime composition builds one DB per database and hands it out twice:
//
//  1. sqlDB, err := sql.Open("mysql", dsn) opens the connection pool of one
//     database.
//  2. db, err := jimumysql.New(sqlDB) wraps it and builds its
//     transaction.Manager.
//  3. db.Manager() goes to application code as a transaction.Transactor.
//  4. db goes to the repository adapters of that database.
//
// Another database gets its own *sql.DB and DB; rule 5 of the transaction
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
//		_, err = session.ExecContext(ctx, "INSERT INTO users (id, name) VALUES (?, ?)", user.ID, user.Name)
//		return err
//	}
//
// Inside Within, Session returns the transaction's Executor; outside, the
// *sql.DB, on which each statement autocommits. A statement that must commit
// with the business data, such as an outbox record, uses TxSession, which
// returns transaction.ErrNoTransaction outside a transaction.
//
// A repository built on sqlc, with the database/sql package of the go
// generator, passes the Executor to the generated New for each statement:
//
//	session, err := r.db.Session(ctx)
//	if err != nil {
//		return err
//	}
//	return queries.New(session).CreateUser(ctx, params)
//
// It leaves the generated WithTx alone, which takes a transaction the
// repository would begin itself, outside the Manager. Prepared queries
// (emit_prepared_queries) are not supported: they prepare on the *sql.DB
// once and run outside the transaction.
//
// The Manager commits and rolls back; repositories run statements only, and
// the Executor of a transaction has no Commit or Rollback. It is not a
// *sql.Tx either: a library that needs one, rather than the four methods of
// Executor, cannot join the transaction. A statement that
// commits through the Executor, such as COMMIT or a DDL statement, which
// MySQL commits implicitly, goes undetected: the statements before it commit
// whatever Within returns.
//
// # Conflicts
//
// The DB classifies MySQL errors 1205 (lock wait timeout) and 1213 (deadlock)
// as conflicts.
//
// # Commit errors
//
// The DB reports a failed COMMIT as rolled back, so Within returns it as fn's
// own error rather than transaction.ErrOutcomeUnknown, in two cases:
//
//   - the ctx passed to Within ended before COMMIT: database/sql does not
//     send COMMIT and rolls back instead, and Within's error matches the
//     ctx's error;
//   - the server answered COMMIT with 1213, a conflict, or 3101, which a
//     Galera or Group Replication cluster returns for a transaction that lost
//     certification.
//
// Any other COMMIT error leaves the outcome unknown, 1205 included: MySQL
// does not promise it rolled the transaction back. A ctx that ends while
// COMMIT is in flight leaves COMMIT to complete or fail on its own.
//
// # Isolation
//
// Transactions begin with the zero sql.TxOptions, the server's default
// isolation level; WithTxOptions sets others for every transaction of the
// DB. A use case that needs another isolation level than the rest gets a
// second DB on the same *sql.DB and repositories built on that DB: a
// repository of the first DB returns transaction.ErrForeignTransaction in the
// second DB's transactions.
//
// # Context
//
// The transaction is bound to the ctx passed to Within. Once that ctx ends,
// database/sql rolls the transaction back on its own, and every later
// statement fails with the ctx's error or sql.ErrTxDone; Within then returns
// fn's error without a Rollback error. A cancellation that interrupts a
// statement makes the MySQL driver close the connection; the server rolls
// back.
package mysql
