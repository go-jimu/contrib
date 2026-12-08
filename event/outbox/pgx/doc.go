// Package pgx is the PostgreSQL outbox.Store of go-jimu, on a
// transaction/pgx DB: records live in a table of the business database, and
// Insert writes in the use case's transaction. PostgreSQL 12 or later is
// required, for AS MATERIALIZED.
//
// # Runtime composition
//
//	db, err := jimupgx.New(pool)               // contrib/transaction/pgx
//	store, err := outboxpgx.New(db)
//	err = store.CreateTable(ctx)               // or run Schema() in a migration
//	ob, err := outbox.New(store, registry, ...) // components/event/outbox
//
// Use cases run in db.Manager().Within, the transaction Insert joins; see
// "Runtime composition" in package outbox for the rest.
//
// # Table
//
// One table, outbox_records by default, holds the records of every Outbox on
// the database; Schema returns its DDL. WithTable accepts a lower case
// identifier of letters, digits, and underscores, not starting with a digit,
// of at most 51 characters, so every index name the Store derives from it
// fits PostgreSQL's 63-byte limit. The name is unqualified: the connection's
// search_path picks the schema.
//
// Times are TIMESTAMPTZ at microsecond precision. The zero time.Time, which
// means unset, is stored as 0001-01-01 00:00:00 UTC and read back as the zero
// time.Time. Identifiers are TEXT in the "C" collation: byte order,
// case-sensitive, and immune to operating system collation changes; CHECK
// constraints bound their length (64 characters for id, 191 for handler and
// lease_owner) without cutting a value whose excess is spaces, as VARCHAR
// would. Create the table from one caller, such as a migration: concurrent
// CREATE TABLE IF NOT EXISTS statements can fail in PostgreSQL.
//
// Events are stored as a JSON array of kind and payload, readable when an
// operator inspects a failed record:
//
//	SELECT id, handler, progress, last_error, events
//	FROM outbox_records WHERE status = 3 ORDER BY created_at;
//
// Status values are those of outbox.Status: 1 pending, 2 done, 3 failed.
// Each status has a partial index, so done records waiting for Purge cost the
// relay nothing.
//
// Retry and Fail store the cause as valid UTF-8 without NUL bytes, at most
// 65535 bytes: PostgreSQL rejects invalid text, and a cause it refused would
// fail the record's every attempt.
//
// # Transactions
//
// Insert writes in ctx's transaction through db.TxSession. Advance joins
// ctx's transaction when there is one, as outbox.MarkDone needs; Complete,
// Retry, Fail, RetryFailed, Skip, Purge, Counts, and Failed do too, and
// otherwise autocommit. Claim leases in one statement, which commits on its
// own when ctx is in no transaction.
package pgx
