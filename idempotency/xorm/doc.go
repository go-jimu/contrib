// Package xorm is the MySQL idempotency.Store of go-jimu, on a
// transaction/xorm DB: idempotency records live in a table of the business
// database so Complete can commit atomically with business writes in the same
// local transaction, while Acquire, Release, and Purge run outside any caller
// transaction on the Store's own connection pool.
//
// # Runtime composition
//
//	db, err := jimuxorm.New(engine)           // contrib/transaction/xorm
//	store, err := idemxorm.New(db)
//	err = store.CreateTable(ctx)              // or run Schema() in a migration
//	guard, err := idempotency.New(store, idempotency.WithTransactor(db.Manager()))
//
// Wrap transactional write use cases with idempotency.DoWithin or
// guard.ExecuteWithin; see "Usage" and "Leases" in package idempotency.
//
// # Table
//
// One table, idempotency_records by default (WithTable), holds the records of
// every Guard on the database; Schema returns its DDL. Times are BIGINT Unix
// microseconds, so the DSN's parseTime and loc settings do not affect them,
// and 0 means unset. Status values are those of idempotency.Status: 1
// in_progress, 2 completed.
//
// Acquire performs an autocommit INSERT IGNORE on the primary key
// (scope, idem_key) first to avoid InnoDB gap-lock deadlocks on fresh keys,
// and falls back to a short SELECT ... FOR UPDATE transaction only when a row
// already exists. Complete joins ctx's active transaction when present,
// holding InnoDB's primary key record lock until commit or rollback so a
// concurrent Acquire cannot steal an expiring lease mid-commit.
package xorm
