package xorm

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/go-jimu/components/message/inbox"
	jimuxorm "github.com/go-jimu/contrib/transaction/xorm"
	"github.com/go-sql-driver/mysql"
)

// DefaultTable is the table a Store uses without WithTable.
const DefaultTable = "inbox_records"

// purgeBatch bounds the rows one Purge statement deletes, so a large purge
// holds locks briefly.
const purgeBatch = 1000

const mysqlErrDupEntry = 1062

// keyLength is the character length of the consumer and message_id columns.
const keyLength = 191

var tableName = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)

// Store is an inbox.Store in a MySQL table of db; see the package
// documentation. Its methods are safe for concurrent use.
type Store struct {
	db    *jimuxorm.DB
	table string
}

var _ inbox.Store = (*Store)(nil)

// Option configures New.
type Option func(*Store)

// WithTable sets the table name, DefaultTable by default.
func WithTable(name string) Option {
	return func(s *Store) { s.table = name }
}

// New returns the Store of db. It returns ErrNilDB or ErrInvalidTable.
func New(db *jimuxorm.DB, opts ...Option) (*Store, error) {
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

// Schema returns the CREATE TABLE statement of the Store's table, for a
// migration tool.
func (s *Store) Schema() string {
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS `%s` ("+`
  consumer     VARCHAR(191) NOT NULL,
  message_id   VARCHAR(191) NOT NULL,
  processed_at BIGINT       NOT NULL,
  PRIMARY KEY (consumer, message_id),
  KEY idx_processed_at (processed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`, s.table)
}

// CreateTable creates the Store's table when it does not exist.
func (s *Store) CreateTable(ctx context.Context) error {
	session, err := s.db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.Exec(s.Schema())
	return err
}

// Record implements inbox.Store: it writes through db.TxSession, so it returns
// transaction.ErrNoTransaction outside a transaction and
// transaction.ErrForeignTransaction in another DB's. On a duplicate key it
// returns inbox.ErrDuplicate while leaving the transaction committable.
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
	if err := checkLength("consumer", consumer, keyLength); err != nil {
		return err
	}
	if err := checkLength("message ID", messageID, keyLength); err != nil {
		return err
	}
	query := fmt.Sprintf("INSERT INTO `%s` (consumer, message_id, processed_at) VALUES (?, ?, ?)", s.table)
	if _, err := session.Exec(query, consumer, messageID, micros(processedAt)); err != nil {
		if isMySQLDuplicate(err) {
			return inbox.ErrDuplicate
		}
		return err
	}
	return nil
}

func isMySQLDuplicate(err error) bool {
	mysqlErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && mysqlErr.Number == mysqlErrDupEntry
}

// Purge implements inbox.Store, deleting records with processed_at < before in
// batches.
func (s *Store) Purge(ctx context.Context, before time.Time) (int64, error) {
	query := fmt.Sprintf("DELETE FROM `%s` WHERE processed_at < ? LIMIT %d", s.table, purgeBatch)
	cutoff := micros(before)
	var total int64
	for {
		session, err := s.db.Session(ctx)
		if err != nil {
			return total, err
		}
		result, err := session.Exec(query, cutoff)
		if err != nil {
			return total, err
		}
		n, err := result.RowsAffected()
		total += n
		if err != nil || n < purgeBatch {
			return total, err
		}
	}
}

// micros stores t as Unix microseconds, the zero time as 0.
func micros(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMicro()
}

// checkLength returns ErrTooLong when value has more characters, as MySQL
// counts them, than limit. See "Table".
func checkLength(column, value string, limit int) error {
	if n := utf8.RuneCountInString(value); n > limit {
		return fmt.Errorf("%w: %s has %d characters, the column holds %d", ErrTooLong, column, n, limit)
	}
	return nil
}
