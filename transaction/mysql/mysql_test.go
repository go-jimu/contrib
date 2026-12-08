package mysql_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	jimumysql "github.com/go-jimu/contrib/transaction/mysql"
	"github.com/go-sql-driver/mysql"
)

// newOfflineDB returns a *sql.DB that never connects: database/sql opens
// connections lazily, and these tests run no statement.
func newOfflineDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", "root:secret@tcp(127.0.0.1:1)/jimu")
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestNewRejectsNilDB(t *testing.T) {
	if _, err := jimumysql.New(nil); !errors.Is(err, jimumysql.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want %v", err, jimumysql.ErrNilDB)
	}
}

func TestNewBuildsManager(t *testing.T) {
	db, err := jimumysql.New(newOfflineDB(t), nil, jimumysql.WithTxOptions(sql.TxOptions{Isolation: sql.LevelSerializable}))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if db.Manager() == nil {
		t.Fatal("Manager() = nil")
	}
}

func TestSessionOutsideTransactionUsesPool(t *testing.T) {
	sqlDB := newOfflineDB(t)
	db, err := jimumysql.New(sqlDB)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	session, err := db.Session(context.Background())
	if err != nil || session != jimumysql.Executor(sqlDB) {
		t.Fatalf("Session() = %v, %v; want the *sql.DB", session, err)
	}
}

func TestIsConflict(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"lock wait timeout", &mysql.MySQLError{Number: 1205}, true},
		{"deadlock", &mysql.MySQLError{Number: 1213}, true},
		{"wrapped deadlock", fmt.Errorf("save: %w", &mysql.MySQLError{Number: 1213}), true},
		{"duplicate key", &mysql.MySQLError{Number: 1062}, false},
		{"not a MySQL error", errors.New("connection reset"), false},
		{"nil", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := jimumysql.IsConflict(tt.err); got != tt.want {
				t.Fatalf("IsConflict(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
