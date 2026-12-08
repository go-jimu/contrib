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
// guard.ExecuteWithin at the use case boundary, on a ctx in no transaction:
// they return transaction.ErrNested otherwise. See "Usage", "Leases", and
// "Transactions" in package idempotency.
//
// # Transactions
//
// Acquire, Release, and Purge run on transaction.Detach(ctx): called with a
// ctx in a transaction, they commit on their own connection, and keep ctx's
// values (the trace, the logger), deadline, and cancellation. The Guard
// already detaches before calling them; the Store detaches again so that a
// direct caller gets the same contract. As "Independent work" in package
// transaction warns, the caller's transaction must not hold the row of the
// same scope and key, or the detached statement waits for it until
// innodb_lock_wait_timeout. Complete joins ctx's transaction.
//
// # Table
//
// One table, idempotency_records by default (WithTable), holds the records of
// every Guard on the database; Schema returns its DDL. Times are BIGINT Unix
// microseconds, so the DSN's parseTime and loc settings do not affect them,
// and 0 means unset. Status values are those of idempotency.Status: 1
// in_progress, 2 completed. Scopes, keys, and owners hold 191 characters,
// and fingerprints 128. A longer value fails with ErrTooLong before it
// reaches MySQL, which would cut excess trailing spaces even in strict mode.
//
// Acquire performs an autocommit INSERT on the primary key (scope, idem_key)
// first to avoid InnoDB gap-lock deadlocks on fresh keys, falling back to a
// short SELECT ... FOR UPDATE transaction only on MySQL duplicate-key error
// 1062 (preserving strict-mode errors such as data too long). Complete joins
// ctx's active transaction when present, holding InnoDB's primary key record
// lock until commit or rollback so a concurrent Acquire cannot steal an
// expiring lease mid-commit. The table uses utf8mb4_0900_bin collation so
// case- and accent-differing keys and owners never collide.
package xorm
