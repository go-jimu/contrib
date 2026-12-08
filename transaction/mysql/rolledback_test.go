package mysql

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestDriverRolledBack(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"ctx ended before COMMIT", errors.Join(errCommitNotSent, context.Canceled), true},
		{"deadlock", &mysql.MySQLError{Number: 1213}, true},
		{"rollback during commit", fmt.Errorf("commit: %w", &mysql.MySQLError{Number: 3101}), true},
		{"lock wait timeout", &mysql.MySQLError{Number: 1205}, false},
		{"other server error", &mysql.MySQLError{Number: 1180}, false},
		{"bare ctx error", context.Canceled, false},
		{"bare ErrTxDone", sql.ErrTxDone, false},
		{"dropped connection", mysql.ErrInvalidConn, false},
		{"bad connection", sqldriver.ErrBadConn, false},
		{"other error", errors.New("connection reset"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := (&driver{}).RolledBack(tt.err); got != tt.want {
				t.Fatalf("RolledBack(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
