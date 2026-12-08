// Package mysql is the MySQL inbox.Store of go-jimu, on a transaction/mysql
// DB: processed (consumer, message_id) keys live in a table of the business
// database, and Record writes in the consumer's transaction, so
// deduplication and business writes commit together.
//
// Import it under another name, such as inboxmysql, next to
// transaction/mysql and github.com/go-sql-driver/mysql.
//
// # Runtime composition
//
//	db, err := jimumysql.New(sqlDB)           // contrib/transaction/mysql
//	store, err := inboxmysql.New(db)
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
// Keys compare byte for byte, in the utf8mb4_0900_bin collation. Consumers
// and message IDs hold 191 characters. A longer key, or one that is not valid
// UTF-8, fails with ErrInvalidKey before it reaches MySQL, which would cut
// excess trailing spaces even in strict mode, and invalid UTF-8 outside it,
// and report another message as a duplicate.
//
// # Deduplication
//
// Record inserts on the primary key (consumer, message_id) and returns MySQL
// error 1062 as inbox.ErrDuplicate; InnoDB leaves the transaction committable.
// Any other error comes back as is. Concurrent transactions recording the
// same key serialize on its record lock.
package mysql
