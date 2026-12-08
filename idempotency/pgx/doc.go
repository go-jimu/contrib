// Package pgx is the PostgreSQL idempotency.Store of go-jimu, on a
// transaction/pgx DB: records live in a table of the business database, so
// Complete commits with the business writes of the use case's transaction.
// PostgreSQL 12 or later is required, for AS MATERIALIZED.
//
// # Runtime composition
//
//	db, err := jimupgx.New(pool)             // contrib/transaction/pgx
//	store, err := idempgx.New(db)
//	err = store.CreateTable(ctx)             // or run Schema() in a migration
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
// detached statement waits for it until lock_timeout, unlimited by default;
// see "Independent work" in package transaction. Complete joins ctx's
// transaction.
//
// # Acquiring
//
// Acquire first runs an autocommit INSERT ... ON CONFLICT DO NOTHING on the
// primary key (scope, idem_key), which acquires a fresh key in one statement.
// When the row exists, a short transaction locks it with SELECT ... FOR
// UPDATE and decides: replay a completed record, report an active lease as
// in progress, or take over an expired one. Complete holds the same row lock
// until the caller's transaction ends, so a concurrent Acquire waits for a
// committing completion and then replays.
//
// Acquire retries a deadlock (40P01) or a serialization failure (40001) up to
// eight times while ctx lives, and returns any other conflict, or the last
// after eight, as an error matching transaction.ErrConflict.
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
// times it is given to microseconds, so the records it returns match what it
// reads back. The zero time.Time, unset (an ExpiresAt that never expires), is
// stored as 0001-01-01 00:00:00 UTC. Scopes, keys, fingerprints, and owners
// are TEXT COLLATE "C", compared byte for byte. A scope, key, or owner longer
// than 191 characters, or a fingerprint longer than 128, fails its CHECK
// constraint with SQLSTATE 23514, where VARCHAR would cut it when the excess
// is spaces. Status values are those of idempotency.Status: 1 in_progress,
// 2 completed.
//
// Create the table from one caller, such as a migration: concurrent CREATE
// TABLE IF NOT EXISTS statements can fail in PostgreSQL.
package pgx
