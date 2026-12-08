// Package xorm adapts xorm.io/xorm to github.com/go-jimu/components/transaction:
// it runs the transactions of one database and gives repositories the session
// of the transaction their ctx is in. The transaction rules, errors, and hooks
// are those of package transaction; read its documentation first.
//
// # Runtime composition
//
// Runtime composition builds one DB per database and hands it out twice:
//
//  1. db, err := xorm.New(engine) wraps the xorm engine of one database and
//     builds its transaction.Manager.
//  2. db.Manager() goes to application code as a transaction.Transactor.
//  3. db goes to the repository adapters of that database.
//
// Another database gets its own engine and DB; rule 5 of the transaction
// package's "Running a use case" applies between them.
//
// # Repositories
//
// A repository calls Session for each statement and runs that one statement
// on the returned session:
//
//	func (r *userRepository) Save(ctx context.Context, user *domain.User) error {
//		session, err := r.db.Session(ctx)
//		if err != nil {
//			return err
//		}
//		_, err = session.Insert(toDO(user))
//		return err
//	}
//
// Inside Within, Session returns the transaction's session; outside, a pool
// session that closes itself after one statement. A statement that must
// commit with the business data, such as an outbox record, uses TxSession,
// which returns transaction.ErrNoTransaction outside a transaction.
//
// The DB commits, rolls back, and closes the transaction's session; a
// repository leaves Close, Commit, and Rollback to it. A repository that ends
// the session itself ends the transaction early, and its later statements may
// autocommit: Session returns ErrSessionEnded from then on, and Within's error
// matches it, with transaction.ErrOutcomeUnknown when fn returned nil. A
// statement that commits through the session, such as COMMIT or a DDL
// statement, which MySQL commits implicitly, goes undetected: the statements
// before it commit whatever Within returns.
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
//   - the ctx passed to Within ended before COMMIT: the DB rolls back
//     instead, and Within's error matches the ctx's error;
//   - the server answered COMMIT with 1213, a conflict, or 3101, which a
//     Galera or Group Replication cluster returns for a transaction that lost
//     certification.
//
// Any other COMMIT error leaves the outcome unknown, 1205 included: MySQL
// does not promise it rolled the transaction back. A ctx that ends while
// COMMIT is in flight leaves COMMIT to complete or fail on its own.
package xorm
