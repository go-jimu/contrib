package pgx

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestDriverRolledBack(t *testing.T) {
	pgErr := func(code, severity string) error {
		return &pgconn.PgError{Code: code, Severity: severity, SeverityUnlocalized: severity}
	}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"commit answered with rollback", pgx.ErrTxCommitRollback, true},
		{"deferred constraint", pgErr("23505", "ERROR"), true},
		{"serialization failure", fmt.Errorf("commit: %w", pgErr("40001", "ERROR")), true},
		{"localized severity of an old server", &pgconn.PgError{Code: "23505", Severity: "FEHLER"}, false},
		{"terminated", pgErr("57P01", "FATAL"), false},
		{"ambiguous result", pgErr("40003", "ERROR"), false},
		{"proxy lost the server", pgErr("08P01", "ERROR"), false},
		{"connection closed before COMMIT", fmt.Errorf("%w: %w", errClosedBeforeCommit, context.Canceled), false},
		{"session ended by a repository", ErrSessionEnded, false},
		{"network error", errors.New("connection reset by peer"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := (&driver{}).RolledBack(tt.err); got != tt.want {
				t.Fatalf("RolledBack(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
