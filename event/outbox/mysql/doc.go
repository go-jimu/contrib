// Package mysql is the MySQL outbox.Store of go-jimu, on a
// transaction/mysql DB: records live in a table of the business database, and
// Insert writes in the use case's transaction. MySQL 8.0 or later is
// required, for FOR UPDATE SKIP LOCKED.
//
// Import it under another name, such as outboxmysql, next to
// transaction/mysql and github.com/go-sql-driver/mysql.
//
// # Runtime composition
//
//	db, err := jimumysql.New(sqlDB)             // contrib/transaction/mysql
//	store, err := outboxmysql.New(db)
//	err = store.CreateTable(ctx)                // or run Schema() in a migration
//	ob, err := outbox.New(store, registry, ...) // components/event/outbox
//
// Use cases run in db.Manager().Within, the transaction Insert joins; see
// "Runtime composition" in package outbox for the rest.
//
// # Table
//
// One table, outbox_records by default (WithTable), holds the records of
// every Outbox on the database; Schema returns its DDL. Times are BIGINT Unix
// microseconds, so the DSN's parseTime and loc settings do not affect them,
// and 0 means unset. Events are stored as JSON text, readable when an
// operator inspects a failed record:
//
//	SELECT id, handler, progress, last_error, events
//	FROM outbox_records WHERE status = 3 ORDER BY created_at;
//
// Status values are those of outbox.Status: 1 pending, 2 done, 3 failed.
// Retry and Fail cut the cause to 65535 bytes on a rune boundary, which
// fits last_error even in tables an earlier release of event/outbox/xorm
// created as TEXT, where a longer cause fails with MySQL error 1406.
//
// Record IDs, must-run event handler names, and lease owners compare byte
// for byte, in the utf8mb4_0900_bin collation. Record IDs hold 64
// characters, and the other two 191. A longer value, or one that is not
// valid UTF-8, fails with ErrInvalidKey before it reaches MySQL, which would
// cut excess trailing spaces even in strict mode, and invalid UTF-8 outside
// it.
//
// # Transactions
//
// Insert writes in ctx's transaction, which must be one of the DB's
// database; CheckTransaction returns the error Insert would get, and writes
// nothing: transaction.ErrNoTransaction outside a transaction,
// transaction.ErrForeignTransaction in another database's, and
// transaction.ErrTransactionDone on a ctx kept past its transaction.
// Claim runs in a transaction of its own. Every other method joins ctx's
// transaction when there is one, as outbox.MarkDone needs of Advance, and
// otherwise autocommits.
package mysql
