package xorm

import "errors"

// Errors returned by this package. Compare with errors.Is.
var (
	// ErrNilDB means New was given a nil DB.
	ErrNilDB = errors.New("idempotency xorm: db is nil")

	// ErrInvalidTable means WithTable was given a name other than letters,
	// digits, and underscores.
	ErrInvalidTable = errors.New("idempotency xorm: table name is invalid")

	// ErrTooLong means a scope, key, fingerprint, or owner is longer than its
	// column. See "Table".
	ErrTooLong = errors.New("idempotency xorm: value is longer than its column")
)
