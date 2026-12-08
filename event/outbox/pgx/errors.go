package pgx

import "errors"

// Errors returned by this package. Compare with errors.Is.
var (
	// ErrNilDB means New was given a nil DB.
	ErrNilDB = errors.New("outbox pgx: db is nil")

	// ErrInvalidTable means WithTable was given a name that is not a lower
	// case PostgreSQL identifier short enough for the Store's index names.
	// See "Table".
	ErrInvalidTable = errors.New("outbox pgx: table name is invalid")
)
