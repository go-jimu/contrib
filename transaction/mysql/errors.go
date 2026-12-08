package mysql

import "errors"

// Errors returned by this package. Compare with errors.Is.
var (
	// ErrNilDB means New was given a nil *sql.DB.
	ErrNilDB = errors.New("mysql: database handle is nil")

	// errCommitNotSent means Commit found the ctx of Within ended and left
	// COMMIT unsent. See "Commit errors".
	errCommitNotSent = errors.New("mysql: transaction rolled back: ctx ended before COMMIT")
)
