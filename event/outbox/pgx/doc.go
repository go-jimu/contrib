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
// Times are TIMESTAMPTZ at microsecond precision; the zero time.Time, unset,
// is stored as 0001-01-01 00:00:00 UTC. Identifiers are TEXT COLLATE "C",
// compared byte for byte. CHECK constraints bound them to 64 characters (id)
// and 191 (handler, lease_owner) and reject a longer value, which VARCHAR
// would cut when the excess is spaces. Create the table from one caller,
// such as a migration: concurrent CREATE TABLE IF NOT EXISTS statements can
// fail in PostgreSQL.
//
// Events are stored as a JSON array of kind and payload, readable when an
// operator inspects a failed record:
//
//	SELECT id, handler, progress, last_error, events
//	FROM outbox_records WHERE status = 3 ORDER BY created_at;
//
// Status values are those of outbox.Status: 1 pending, 2 done, 3 failed.
// Each status has a partial index, so done records waiting for Purge cost the
// relay nothing. Retry and Fail store the cause as valid UTF-8 without NUL
// bytes, at most 65535 bytes: PostgreSQL rejects other text, and a refused
// cause would fail the record's every attempt.
//
// # Transactions
//
// Insert writes in ctx's transaction, which must be one of the DB's
// database; CheckTransaction returns the error Insert would get, and writes
// nothing: transaction.ErrNoTransaction outside a transaction,
// transaction.ErrForeignTransaction in another database's, and
// transaction.ErrTransactionDone on a ctx kept past its transaction.
// Claim leases in one statement. Every other method joins ctx's transaction
// when there is one, as outbox.MarkDone needs of Advance, and otherwise
// autocommits, as Claim does.
package pgx
