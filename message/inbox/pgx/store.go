package pgx

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"github.com/go-jimu/components/message/inbox"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
)

// DefaultTable is the table a Store uses without WithTable.
const DefaultTable = "inbox_records"

// purgeBatch bounds the rows one Purge statement deletes, so a large purge
// holds locks briefly.
const purgeBatch = 1000

// indexSuffix names the processed_at index of a table, after the table name.
const indexSuffix = "_processed_idx"

// tableName accepts a lower case identifier that, with the index suffix, fits
// PostgreSQL's 63-byte identifier limit.
var tableName = regexp.MustCompile(fmt.Sprintf(`^[a-z_][a-z0-9_]{0,%d}$`, 62-len(indexSuffix)))

// Store is an inbox.Store in a PostgreSQL table of db; see the package
// documentation. Its methods are safe for concurrent use.
type Store struct {
	db    *jimupgx.DB
	table string
}

var _ inbox.Store = (*Store)(nil)

// Option configures New.
type Option func(*Store)

// WithTable sets the table name, DefaultTable by default. See "Table" for the
// names it accepts.
func WithTable(name string) Option {
	return func(s *Store) { s.table = name }
}

// New returns the Store of db. It returns ErrNilDB or ErrInvalidTable.
func New(db *jimupgx.DB, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	s := &Store{db: db, table: DefaultTable}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if !tableName.MatchString(s.table) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidTable, s.table)
	}
	return s, nil
}

// Schema returns the statements that create the Store's table and its index,
// for a migration tool. See "Table".
func (s *Store) Schema() string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s (
  consumer     TEXT COLLATE "C" NOT NULL CHECK (char_length(consumer) <= 191),
  message_id   TEXT COLLATE "C" NOT NULL CHECK (char_length(message_id) <= 191),
  processed_at TIMESTAMPTZ  NOT NULL,
  PRIMARY KEY (consumer, message_id)
);
CREATE INDEX IF NOT EXISTS %[2]s ON %[1]s (processed_at);
`, quote(s.table), quote(s.table+indexSuffix))
}

// CreateTable runs Schema on the connection pool.
func (s *Store) CreateTable(ctx context.Context) error {
	session, err := s.db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.Exec(ctx, s.Schema())
	return err
}

// Record implements inbox.Store: it writes through db.TxSession, so it returns
// transaction.ErrNoTransaction outside a transaction and
// transaction.ErrForeignTransaction in another DB's. On a duplicate key it
// returns inbox.ErrDuplicate while leaving the transaction committable. See
// "Deduplication".
func (s *Store) Record(ctx context.Context, consumer, messageID string, processedAt time.Time) error {
	session, err := s.db.TxSession(ctx)
	if err != nil {
		return err
	}
	if consumer == "" {
		return inbox.ErrEmptyConsumer
	}
	if messageID == "" {
		return inbox.ErrEmptyMessageID
	}
	tag, err := session.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s (consumer, message_id, processed_at) VALUES ($1, $2, $3) "+
			"ON CONFLICT (consumer, message_id) DO NOTHING", quote(s.table)),
		consumer, messageID, processedAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return inbox.ErrDuplicate
	}
	return nil
}

// Purge implements inbox.Store, deleting records with processed_at < before
// in batches. A batch skips the records another transaction has locked.
func (s *Store) Purge(ctx context.Context, before time.Time) (int64, error) {
	query := fmt.Sprintf(`WITH doomed AS MATERIALIZED (
  SELECT consumer, message_id FROM %[1]s WHERE processed_at < $1 LIMIT %[2]d FOR UPDATE SKIP LOCKED
)
DELETE FROM %[1]s AS r USING doomed
WHERE r.consumer = doomed.consumer AND r.message_id = doomed.message_id`, quote(s.table), purgeBatch)
	var total int64
	for {
		session, err := s.db.Session(ctx)
		if err != nil {
			return total, err
		}
		tag, err := session.Exec(ctx, query, before)
		if err != nil {
			return total, err
		}
		n := tag.RowsAffected()
		total += n
		if n < purgeBatch {
			return total, nil
		}
	}
}

// quote returns name as a quoted identifier; New allows only names that
// need no escaping.
func quote(name string) string {
	return `"` + name + `"`
}
