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
// Inside Within, Session returns the transaction's session; outside, a session
// on the connection pool that closes itself after one statement. The DB ends
// and closes the transaction's session when the Manager commits or rolls back,
// so repositories leave Close, Commit, and Rollback to it. A repository that
// ends the transaction's session itself ends the transaction early: Session
// returns ErrSessionEnded for later statements, and Within returns an error
// matching ErrSessionEnded, and transaction.ErrOutcomeUnknown when fn
// returned nil. Treat it as an unknown outcome: statements run on the ended
// session may have autocommitted.
//
// A statement that must not run outside a transaction, such as an outbox
// record that must commit with the business data, uses TxSession instead: it
// returns transaction.ErrNoTransaction where Session would return a pool
// session.
//
// The transaction package's "Repositories" section covers the rest: the
// errors Session passes through, and WithinOrJoin for a write that must be
// atomic on its own.
//
// # Conflicts
//
// The DB classifies MySQL errors 1205 (lock wait timeout) and 1213 (deadlock)
// as conflicts; see the transaction package's "Conflict and unknown outcome".
// It recognizes no other database's conflict errors.
//
// # Commit errors
//
// The DB reports a failed COMMIT as rolled back, which keeps Within from
// returning transaction.ErrOutcomeUnknown (see "Conflict and unknown
// outcome" in package transaction), in two cases:
//
//   - the ctx passed to Within ended before COMMIT: the DB rolls back instead
//     of committing, and Within returns an error matching the ctx's error,
//     as it returns fn's own error;
//   - the server answered COMMIT with error 1213, which Within returns as
//     transaction.ErrConflict, or 3101, which a Galera or Group Replication
//     cluster returns for a transaction that lost certification.
//
// Every other COMMIT error leaves the outcome unknown, error 1205 included:
// MySQL does not promise that an error answering COMMIT rolled the
// transaction back, and a dropped connection may have committed. When the
// ctx ends while COMMIT is in flight, COMMIT completes or fails on its own.
package xorm
