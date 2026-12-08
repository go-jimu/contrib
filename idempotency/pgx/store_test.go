package pgx_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-jimu/components/idempotency"
	idempgx "github.com/go-jimu/contrib/idempotency/pgx"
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
	if _, err := idempgx.New(nil); !errors.Is(err, idempgx.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want ErrNilDB", err)
	}
	db := newOfflineDB(t)
	for _, name := range []string{"", "idem; DROP TABLE x", `idem"`, "Idem", "1idem", "app.idem", strings.Repeat("a", 52)} {
		if _, err := idempgx.New(db, idempgx.WithTable(name)); !errors.Is(err, idempgx.ErrInvalidTable) {
			t.Errorf("New(WithTable(%q)) error = %v, want ErrInvalidTable", name, err)
		}
	}
	for _, name := range []string{"idem", "_idem_2", strings.Repeat("a", 51)} {
		if _, err := idempgx.New(db, idempgx.WithTable(name)); err != nil {
			t.Errorf("New(WithTable(%q)) error = %v, want nil", name, err)
		}
	}
}

func TestSchemaNamesTableAndIndex(t *testing.T) {
	store, err := idempgx.New(newOfflineDB(t), idempgx.WithTable("custom_idempotency"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	schema := store.Schema()
	for _, want := range []string{
		`CREATE TABLE IF NOT EXISTS "custom_idempotency"`,
		`"custom_idempotency_expires_idx" ON "custom_idempotency" (expires_at)`,
		`PRIMARY KEY (scope, idem_key)`,
		`COLLATE "C"`,
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("Schema() lacks %s:\n%s", want, schema)
		}
	}
}

func TestAcquireRejectsEmptyKey(t *testing.T) {
	store, err := idempgx.New(newOfflineDB(t))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := store.Acquire(context.Background(), idempotency.AcquireRequest{Key: "k"}); !errors.Is(err, idempotency.ErrEmptyScope) {
		t.Fatalf("Acquire(no scope) error = %v, want ErrEmptyScope", err)
	}
	if _, err := store.Acquire(context.Background(), idempotency.AcquireRequest{Scope: "s"}); !errors.Is(err, idempotency.ErrEmptyKey) {
		t.Fatalf("Acquire(no key) error = %v, want ErrEmptyKey", err)
	}
}
