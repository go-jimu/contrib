package pgx_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-jimu/components/event/outbox"
	"github.com/go-jimu/components/transaction"
	outboxpgx "github.com/go-jimu/contrib/event/outbox/pgx"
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
	if _, err := outboxpgx.New(nil); !errors.Is(err, outboxpgx.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want ErrNilDB", err)
	}
	db := newOfflineDB(t)
	for _, name := range []string{
		"",
		"outbox; DROP TABLE x",
		`outbox"`,
		"Outbox",                // folds to lower case unquoted
		"1outbox",               // needs quoting unquoted
		"app.outbox",            // schema comes from search_path
		strings.Repeat("a", 52), // index names would pass 63 bytes
	} {
		if _, err := outboxpgx.New(db, outboxpgx.WithTable(name)); !errors.Is(err, outboxpgx.ErrInvalidTable) {
			t.Errorf("New(WithTable(%q)) error = %v, want ErrInvalidTable", name, err)
		}
	}
	for _, name := range []string{"outbox", "_outbox_2", strings.Repeat("a", 51)} {
		if _, err := outboxpgx.New(db, outboxpgx.WithTable(name)); err != nil {
			t.Errorf("New(WithTable(%q)) error = %v, want nil", name, err)
		}
	}
}

func TestSchemaNamesTableAndIndexes(t *testing.T) {
	store, err := outboxpgx.New(newOfflineDB(t), outboxpgx.WithTable("custom_outbox"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	schema := store.Schema()
	for _, want := range []string{
		`CREATE TABLE IF NOT EXISTS "custom_outbox"`,
		`"custom_outbox_pending_idx" ON "custom_outbox" (handler, next_attempt_at) WHERE status = 1`,
		`"custom_outbox_failed_idx" ON "custom_outbox" (created_at) WHERE status = 3`,
		`"custom_outbox_done_idx" ON "custom_outbox" (updated_at) WHERE status = 2`,
		`COLLATE "C"`,
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("Schema() lacks %s:\n%s", want, schema)
		}
	}
}

func TestStatementsWithoutWork(t *testing.T) {
	store, err := outboxpgx.New(newOfflineDB(t))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	ctx := context.Background()
	if err := store.Insert(ctx, nil); !errors.Is(err, transaction.ErrNoTransaction) {
		t.Fatalf("Insert(nil) outside a transaction error = %v, want ErrNoTransaction", err)
	}
	for _, limit := range []int{-1, 0} {
		if recs, err := store.Failed(ctx, limit); err != nil || recs != nil {
			t.Fatalf("Failed(%d) = (%v, %v), want (nil, nil)", limit, recs, err)
		}
	}
	if recs, err := store.Claim(ctx, outbox.ClaimRequest{Limit: 10}); err != nil || recs != nil {
		t.Fatalf("Claim(no handlers) = (%v, %v), want (nil, nil)", recs, err)
	}
	if recs, err := store.Claim(ctx, outbox.ClaimRequest{Handlers: []string{"a"}}); err != nil || recs != nil {
		t.Fatalf("Claim(no limit) = (%v, %v), want (nil, nil)", recs, err)
	}
	if n, err := store.RetryFailed(ctx, nil, time.Time{}); err != nil || n != 0 {
		t.Fatalf("RetryFailed(no handlers) = (%d, %v), want (0, nil)", n, err)
	}
}
