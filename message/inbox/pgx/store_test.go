package pgx_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-jimu/components/message/inbox"
	"github.com/go-jimu/components/transaction"
	inboxpgx "github.com/go-jimu/contrib/message/inbox/pgx"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newOfflineDB returns a DB whose pool never connects: pgxpool opens
// connections lazily, and these tests run no statement.
func newOfflineDB(t *testing.T) *jimupgx.DB {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), "postgres://jimu:secret@127.0.0.1:1/jimu")
	if err != nil {
		t.Fatalf("pgxpool.New() error = %v", err)
	}
	t.Cleanup(pool.Close)
	db, err := jimupgx.New(pool)
	if err != nil {
		t.Fatalf("jimupgx.New() error = %v", err)
	}
	return db
}

func TestNewValidatesTable(t *testing.T) {
	if _, err := inboxpgx.New(nil); !errors.Is(err, inboxpgx.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want ErrNilDB", err)
	}
	db := newOfflineDB(t)
	for _, name := range []string{"", "inbox; DROP TABLE x", `inbox"`, "Inbox", "1inbox", "app.inbox", strings.Repeat("a", 50)} {
		if _, err := inboxpgx.New(db, inboxpgx.WithTable(name)); !errors.Is(err, inboxpgx.ErrInvalidTable) {
			t.Errorf("New(WithTable(%q)) error = %v, want ErrInvalidTable", name, err)
		}
	}
	for _, name := range []string{"inbox", "_inbox_2", strings.Repeat("a", 49)} {
		if _, err := inboxpgx.New(db, inboxpgx.WithTable(name)); err != nil {
			t.Errorf("New(WithTable(%q)) error = %v, want nil", name, err)
		}
	}
}

func TestSchemaNamesTableAndIndex(t *testing.T) {
	store, err := inboxpgx.New(newOfflineDB(t), inboxpgx.WithTable("custom_inbox"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	schema := store.Schema()
	for _, want := range []string{
		`CREATE TABLE IF NOT EXISTS "custom_inbox"`,
		`"custom_inbox_processed_idx" ON "custom_inbox" (processed_at)`,
		`PRIMARY KEY (consumer, message_id)`,
		`COLLATE "C"`,
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("Schema() lacks %s:\n%s", want, schema)
		}
	}
}

func TestRecordNeedsTransaction(t *testing.T) {
	store, err := inboxpgx.New(newOfflineDB(t))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	err = store.Record(context.Background(), "consumer", "msg-1", time.Now())
	if !errors.Is(err, transaction.ErrNoTransaction) {
		t.Fatalf("Record() outside a transaction error = %v, want ErrNoTransaction", err)
	}
	if errors.Is(err, inbox.ErrDuplicate) {
		t.Fatalf("Record() error = %v must not match ErrDuplicate", err)
	}
}
