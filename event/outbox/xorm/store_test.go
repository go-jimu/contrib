package xorm_test

import (
	"errors"
	"strings"
	"testing"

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

	store, err := outboxxorm.New(db, outboxxorm.WithTable("custom_outbox"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if !strings.Contains(store.Schema(), "`custom_outbox`") {
		t.Fatalf("Schema() = %s, want custom_outbox table", store.Schema())
	}
}
