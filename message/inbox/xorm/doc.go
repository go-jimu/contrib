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
// Record inserts on the primary key (consumer, message_id) and maps MySQL
// duplicate-key error 1062 to inbox.ErrDuplicate while preserving strict-mode
// errors (such as data too long) and leaving the active InnoDB transaction
// committable. Concurrent transactions serialize on InnoDB's primary key
// record lock. The table uses utf8mb4_0900_bin collation so case- and
// accent-differing keys never collide. Consumers and message IDs hold 191
// characters: a longer one fails with ErrTooLong before it reaches MySQL,
// which would cut excess trailing spaces even in strict mode and report a
// different message as a duplicate.
package xorm
