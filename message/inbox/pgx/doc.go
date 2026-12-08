// Package pgx is the PostgreSQL inbox.Store of go-jimu, on a transaction/pgx
// DB: processed (consumer, message_id) keys live in a table of the business
// database, and Record writes in the consumer's local transaction, so
// deduplication and business writes commit or roll back together.
// PostgreSQL 12 or later is required, for AS MATERIALIZED.
//
// # Runtime composition
//
//	db, err := jimupgx.New(pool)              // contrib/transaction/pgx
//	store, err := inboxpgx.New(db)
//	err = store.CreateTable(ctx)              // or run Schema() in a migration
//	ib, err := inbox.New(store, db.Manager()) // components/message/inbox
//
// Use cases run through ib.Within, ib.JoinTx, or ib.Middleware; see "Usage"
// and "Middleware" in package inbox for the rest.
//
// # Table
//
// One table, inbox_records by default, holds the processed message keys of
// every Inbox on the database; Schema returns its DDL. WithTable accepts a
// lower case identifier of letters, digits, and underscores, not starting
// with a digit, of at most 49 characters, so the index name the Store derives
// from it fits PostgreSQL's 63-byte limit. The name is unqualified: the
// connection's search_path picks the schema.
//
// processed_at is a TIMESTAMPTZ at microsecond precision. Keys are TEXT in
// the "C" collation: byte order, case-sensitive, and immune to operating
// system collation changes. A key longer than 191 characters fails its CHECK
// constraint with SQLSTATE 23514; VARCHAR(191) would instead cut a key whose
// excess is spaces, merging two keys into one.
//
// Create the table from one caller, such as a migration: concurrent CREATE
// TABLE IF NOT EXISTS statements can fail in PostgreSQL.
//
// # Deduplication
//
// Record runs INSERT ... ON CONFLICT (consumer, message_id) DO NOTHING and
// returns inbox.ErrDuplicate when it inserted no row. The statement never
// fails on a duplicate, so the transaction stays committable; any other
// error, such as an overlong key, aborts it and comes back as is. A
// concurrent transaction recording the same key waits for the first one to
// end: it returns inbox.ErrDuplicate when the first committed, and inserts
// when the first rolled back. Under pgx.RepeatableRead or pgx.Serializable,
// it may instead fail with SQLSTATE 40001, which Within returns as
// transaction.ErrConflict.
package pgx
