package xorm_test

import (
	"errors"
	"strings"
	"testing"

	idemxorm "github.com/go-jimu/contrib/idempotency/xorm"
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
	if _, err := idemxorm.New(nil); !errors.Is(err, idemxorm.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want ErrNilDB", err)
	}

	db := newOfflineDB(t)
	if _, err := idemxorm.New(db, idemxorm.WithTable("idem; DROP TABLE x")); !errors.Is(err, idemxorm.ErrInvalidTable) {
		t.Fatalf("New(invalid table) error = %v, want ErrInvalidTable", err)
	}

	store, err := idemxorm.New(db, idemxorm.WithTable("custom_idempotency"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if !strings.Contains(store.Schema(), "`custom_idempotency`") {
		t.Fatalf("Schema() = %s, want custom_idempotency table", store.Schema())
	}
}
