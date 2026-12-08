// Package xorm is the MySQL inbox.Store of go-jimu, on a transaction/xorm DB:
// processed (consumer, message_id) keys live in a table of the business
// database, and Record writes in the consumer's local transaction so
// deduplication and business writes commit or roll back together.
//
// # Runtime composition
//
//	db, err := jimuxorm.New(engine)           // contrib/transaction/xorm
//	store, err := inboxxorm.New(db)
//	err = store.CreateTable(ctx)              // or run Schema() in a migration
//	ib, err := inbox.New(store, db.Manager()) // components/message/inbox
//
// Use cases run through ib.Within, ib.JoinTx, or ib.Middleware; see "Usage"
// and "Middleware" in package inbox for the rest.
//
// # Table
//
// One table, inbox_records by default (WithTable), holds the processed message
// keys of every Inbox on the database; Schema returns its DDL. Times are
// BIGINT Unix microseconds, so the DSN's parseTime and loc settings do not
// affect them, and 0 means unset.
//
// Record uses INSERT IGNORE on the primary key (consumer, message_id) and
// checks RowsAffected: a duplicate returns inbox.ErrDuplicate without
// aborting the active transaction, and concurrent transactions serialize on
// InnoDB's primary key record lock.
package xorm
