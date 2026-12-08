package xorm

import "errors"

// Errors returned by this package. Compare with errors.Is.
var (
	// ErrNilDB means New was given a nil DB.
	ErrNilDB = errors.New("inbox xorm: db is nil")

	// ErrInvalidTable means WithTable was given a name other than letters,
	// digits, and underscores.
	ErrInvalidTable = errors.New("inbox xorm: table name is invalid")

	// ErrTooLong means a consumer or message ID has more characters than its column holds,
	// which MySQL would cut instead of rejecting. See "Table".
	ErrTooLong = errors.New("inbox xorm: value is longer than its column")
)
