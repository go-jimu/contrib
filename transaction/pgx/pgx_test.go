package pgx_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/go-jimu/components/transaction"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newOfflinePool returns a pool that never connects: pgxpool opens
// connections lazily, and these tests run no statement.
func newOfflinePool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), "postgres://jimu:secret@127.0.0.1:1/jimu")
	if err != nil {
		t.Fatalf("pgxpool.New() error = %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestNewRejectsNilPool(t *testing.T) {
	if _, err := jimupgx.New(nil); !errors.Is(err, jimupgx.ErrNilPool) {
		t.Fatalf("New(nil) error = %v, want %v", err, jimupgx.ErrNilPool)
	}
}

func TestNewBuildsManager(t *testing.T) {
	db, err := jimupgx.New(newOfflinePool(t), nil, jimupgx.WithTxOptions(pgx.TxOptions{IsoLevel: pgx.Serializable}))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if db.Manager() == nil {
		t.Fatal("Manager() = nil")
	}
}

func TestSessionOutsideTransactionUsesPool(t *testing.T) {
	pool := newOfflinePool(t)
	db, err := jimupgx.New(pool)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	session, err := db.Session(context.Background())
	if err != nil {
		t.Fatalf("Session() error = %v", err)
	}
	if got, ok := session.(*pgxpool.Pool); !ok || got != pool {
		t.Fatalf("Session() = %T, want the DB's pool", session)
	}
	if _, err := db.TxSession(context.Background()); !errors.Is(err, transaction.ErrNoTransaction) {
		t.Fatalf("TxSession() error = %v, want %v", err, transaction.ErrNoTransaction)
	}
	// A detached ctx is in no transaction either.
	if session, err := db.Session(transaction.Detach(context.Background())); err != nil || session != jimupgx.Executor(pool) {
		t.Fatalf("Session(Detach) = %v, %v; want the pool", session, err)
	}
}

func TestIsConflict(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"serialization failure", &pgconn.PgError{Code: "40001"}, true},
		{"deadlock", &pgconn.PgError{Code: "40P01"}, true},
		{"lock not available", &pgconn.PgError{Code: "55P03"}, true},
		{"wrapped deadlock", fmt.Errorf("save: %w", &pgconn.PgError{Code: "40P01"}), true},
		{"joined serialization failure", errors.Join(errors.New("commit"), &pgconn.PgError{Code: "40001"}), true},
		{"unique violation", &pgconn.PgError{Code: "23505"}, false},
		{"in failed transaction", &pgconn.PgError{Code: "25P02"}, false},
		{"query canceled", &pgconn.PgError{Code: "57014"}, false},
		{"commit resulted in rollback", pgx.ErrTxCommitRollback, false},
		{"not a PostgreSQL error", errors.New("connection reset"), false},
		{"nil", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := jimupgx.IsConflict(tt.err); got != tt.want {
				t.Fatalf("IsConflict(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
