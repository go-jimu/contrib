// Package pgx is the PostgreSQL idempotency.Store of go-jimu, on a
// transaction/pgx DB: idempotency records live in a table of the business
// database, so Complete commits atomically with the business writes of the
// same local transaction, while Acquire, Release, and Purge run outside any
// caller transaction on the connection pool. PostgreSQL 12 or later is
// required, for AS MATERIALIZED.
//
// # Runtime composition
//
//	db, err := jimupgx.New(pool)             // contrib/transaction/pgx
//	store, err := idempgx.New(db)
//	err = store.CreateTable(ctx)             // or run Schema() in a migration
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
// lock_timeout, which is unlimited by default. Complete joins ctx's
// transaction.
//
// # Acquiring
//
// Acquire first runs an autocommit INSERT ... ON CONFLICT DO NOTHING on the
// primary key (scope, idem_key). A fresh key is acquired in that one
// statement; concurrent inserts of the same key wait for the first and then
// insert nothing. Only when the row exists does Acquire open a short
// transaction that locks it with SELECT ... FOR UPDATE and decides: replay a
// completed record, report an active lease as in progress, or take over an
// expired one. Complete, inside the caller's transaction, holds the same row
// lock until that transaction ends, so a concurrent Acquire cannot take over
// a lease whose completion is committing: it waits, and then replays.
//
// Acquire retries a deadlock (SQLSTATE 40P01) or a serialization failure
// (40001) up to eight times while ctx lives, and returns any other conflict,
// or the last after eight, as an error matching transaction.ErrConflict.
//
// # Table
//
// One table, idempotency_records by default, holds the records of every
// Guard on the database; Schema returns its DDL. WithTable accepts a lower
// case identifier of letters, digits, and underscores, not starting with a
// digit, of at most 51 characters, so the index name the Store derives from
// it fits PostgreSQL's 63-byte limit. The name is unqualified: the
// connection's search_path picks the schema.
//
// Times are TIMESTAMPTZ at microsecond precision; the Store truncates the
// times it is given to microseconds, so the records it returns match the
// records it reads back. The zero time.Time, which means unset (an ExpiresAt
// that never expires), is stored as 0001-01-01 00:00:00 UTC and read back as
// the zero time.Time. Keys, fingerprints, and owners are TEXT in the "C"
// collation: byte order, case-sensitive, and immune to operating system
// collation changes. A scope, key, or owner longer than 191 characters, or a
// fingerprint longer than 128, fails its CHECK constraint with SQLSTATE
// 23514; VARCHAR would instead cut a value whose excess is spaces, merging
// two keys into one. Status values are those of idempotency.Status: 1
// in_progress, 2 completed.
//
// Create the table from one caller, such as a migration: concurrent CREATE
// TABLE IF NOT EXISTS statements can fail in PostgreSQL.
package pgx
