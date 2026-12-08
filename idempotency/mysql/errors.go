package mysql

import "errors"

// Errors returned by this package. Compare with errors.Is.
var (
	// ErrNilDB means New was given a nil DB.
	ErrNilDB = errors.New("idempotency mysql: db is nil")

	// ErrInvalidTable means WithTable was given a name other than letters,
	// digits, and underscores.
	ErrInvalidTable = errors.New("idempotency mysql: table name is invalid")

	// ErrInvalidKey means a scope, key, fingerprint, or owner is longer than its column or not valid
	// UTF-8, which MySQL would cut instead of rejecting. See "Table".
	ErrInvalidKey = errors.New("idempotency mysql: value does not fit its column")
)
