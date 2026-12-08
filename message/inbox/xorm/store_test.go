package xorm_test

import (
	"errors"
	"strings"
	"testing"

	inboxxorm "github.com/go-jimu/contrib/message/inbox/xorm"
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
	if _, err := inboxxorm.New(nil); !errors.Is(err, inboxxorm.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want ErrNilDB", err)
	}

	db := newOfflineDB(t)
	if _, err := inboxxorm.New(db, inboxxorm.WithTable("inbox; DROP TABLE x")); !errors.Is(err, inboxxorm.ErrInvalidTable) {
		t.Fatalf("New(invalid table) error = %v, want ErrInvalidTable", err)
	}
	if _, err := inboxxorm.New(db, inboxxorm.WithTable(strings.Repeat("a", 65))); !errors.Is(err, inboxxorm.ErrInvalidTable) {
		t.Fatalf("New(65-char table) error = %v, want ErrInvalidTable", err)
	}

	store, err := inboxxorm.New(db, inboxxorm.WithTable("custom_inbox"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if !strings.Contains(store.Schema(), "`custom_inbox`") || !strings.Contains(store.Schema(), "COLLATE=utf8mb4_0900_bin") {
		t.Fatalf("Schema() = %s, want custom_inbox table with utf8mb4_0900_bin", store.Schema())
	}
}
