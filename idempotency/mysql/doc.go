// Package mysql is the MySQL idempotency.Store of go-jimu, on a
// transaction/mysql DB: records live in a table of the business database, so
// Complete commits with the business writes of the use case's transaction.
//
// Import it under another name, such as idemmysql, next to
// github.com/go-jimu/contrib/transaction/mysql and
// github.com/go-sql-driver/mysql.
//
// # Runtime composition
//
//	db, err := jimumysql.New(sqlDB)           // contrib/transaction/mysql
//	store, err := idemmysql.New(db)
//	err = store.CreateTable(ctx)              // or run Schema() in a migration
//	guard, err := idempotency.New(store, idempotency.WithTransactor(db.Manager()))
//
// See "Usage", "Leases", and "Transactions" in package idempotency for the
// rest.
//
// # Transactions
//
// Acquire, Release, and Purge run on transaction.Detach(ctx): they commit on
// their own connection and keep ctx's values, deadline, and cancellation.
// When the caller's transaction holds the row of the same scope and key, the
// detached statement waits for it until innodb_lock_wait_timeout; see
// "Independent work" in package transaction. Complete joins ctx's
// transaction.
//
// # Acquiring
//
// Acquire first runs an autocommit INSERT on the primary key (scope,
// idem_key), which acquires a fresh key in one statement without the gap
// locks and lock upgrades that deadlock concurrent SELECT ... FOR UPDATE
// transactions. On duplicate-key error 1062, a short transaction locks the
// row with SELECT ... FOR UPDATE and decides: replay a completed record,
// report an active lease as in progress, or take over an expired one. Any
// other insert error comes back as is. Complete holds the same row lock until
// the caller's transaction ends, so a concurrent Acquire waits for a
// committing completion.
//
// # Table
//
// One table, idempotency_records by default (WithTable), holds the records of
// every Guard on the database; Schema returns its DDL. Times are BIGINT Unix
// microseconds, so the DSN's parseTime and loc settings do not affect them,
// and 0 means unset. Status values are those of idempotency.Status: 1
// in_progress, 2 completed.
//
// Scopes, keys, and owners compare byte for byte, in the utf8mb4_0900_bin
// collation. They hold 191 characters, and fingerprints 128. A longer value,
// or one that is not valid UTF-8, fails with ErrInvalidKey before it reaches
// MySQL, which would cut excess trailing spaces even in strict mode, and
// invalid UTF-8 outside it.
package mysql
