package mysql_test

import (
	"database/sql"
	"errors"
	"strings"
	"testing"

	idemmysql "github.com/go-jimu/contrib/idempotency/mysql"
	jimumysql "github.com/go-jimu/contrib/transaction/mysql"
	_ "github.com/go-sql-driver/mysql"
)

func newOfflineDB(t *testing.T) *jimumysql.DB {
	t.Helper()
	sqlDB, err := sql.Open("mysql", "root:secret@tcp(127.0.0.1:1)/jimu")
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	db, err := jimumysql.New(sqlDB)
	if err != nil {
		t.Fatalf("jimumysql.New() error = %v", err)
	}
	return db
}

func TestNewValidationAndSchema(t *testing.T) {
	if _, err := idemmysql.New(nil); !errors.Is(err, idemmysql.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want ErrNilDB", err)
	}

	db := newOfflineDB(t)
	if _, err := idemmysql.New(db, idemmysql.WithTable("idem; DROP TABLE x")); !errors.Is(err, idemmysql.ErrInvalidTable) {
		t.Fatalf("New(invalid table) error = %v, want ErrInvalidTable", err)
	}
	if _, err := idemmysql.New(db, idemmysql.WithTable(strings.Repeat("a", 65))); !errors.Is(err, idemmysql.ErrInvalidTable) {
		t.Fatalf("New(65-char table) error = %v, want ErrInvalidTable", err)
	}

	store, err := idemmysql.New(db, idemmysql.WithTable("custom_idempotency"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if !strings.Contains(store.Schema(), "`custom_idempotency`") || !strings.Contains(store.Schema(), "COLLATE=utf8mb4_0900_bin") {
		t.Fatalf("Schema() = %s, want custom_idempotency table with utf8mb4_0900_bin", store.Schema())
	}
}
