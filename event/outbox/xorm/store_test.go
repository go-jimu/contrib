package xorm_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/go-jimu/components/transaction"
	outboxxorm "github.com/go-jimu/contrib/event/outbox/xorm"
	jimuxorm "github.com/go-jimu/contrib/transaction/xorm"
	_ "github.com/go-sql-driver/mysql"
	xormio "xorm.io/xorm"
)

func newOfflineDB(t *testing.T) *jimuxorm.DB {
	t.Helper()
	engine, err := xormio.NewEngine("mysql", "root:secret@tcp(127.0.0.1:1)/jimu")
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	db, err := jimuxorm.New(engine)
	if err != nil {
		t.Fatalf("jimuxorm.New() error = %v", err)
	}
	return db
}

func TestNewValidationAndSchema(t *testing.T) {
	if _, err := outboxxorm.New(nil); !errors.Is(err, outboxxorm.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want ErrNilDB", err)
	}

	db := newOfflineDB(t)
	if _, err := outboxxorm.New(db, outboxxorm.WithTable("outbox; DROP TABLE x")); !errors.Is(err, outboxxorm.ErrInvalidTable) {
		t.Fatalf("New(invalid table) error = %v, want ErrInvalidTable", err)
	}
	if _, err := outboxxorm.New(db, outboxxorm.WithTable(strings.Repeat("a", 65))); !errors.Is(err, outboxxorm.ErrInvalidTable) {
		t.Fatalf("New(65-char table) error = %v, want ErrInvalidTable", err)
	}

	store, err := outboxxorm.New(db, outboxxorm.WithTable("custom_outbox"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if !strings.Contains(store.Schema(), "`custom_outbox`") || !strings.Contains(store.Schema(), "COLLATE=utf8mb4_0900_bin") {
		t.Fatalf("Schema() = %s, want custom_outbox table with utf8mb4_0900_bin", store.Schema())
	}
	if err := store.Insert(t.Context(), nil); !errors.Is(err, transaction.ErrNoTransaction) {
		t.Fatalf("Insert(nil) outside tx error = %v, want ErrNoTransaction", err)
	}
	if recs, err := store.Failed(t.Context(), -1); err != nil || recs != nil {
		t.Fatalf("Failed(-1) = (%v, %v), want (nil, nil)", recs, err)
	}
	if recs, err := store.Failed(t.Context(), 0); err != nil || recs != nil {
		t.Fatalf("Failed(0) = (%v, %v), want (nil, nil)", recs, err)
	}
}
