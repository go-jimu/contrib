package pgx

import "errors"

// Errors returned by this package. Compare with errors.Is.
var (
	// ErrNilPool means New was given a nil *pgxpool.Pool.
	ErrNilPool = errors.New("pgx pool is nil")

	// ErrSessionEnded means a repository ended the transaction itself, by
	// running COMMIT or ROLLBACK through its Executor, before the Manager
	// did. Session returns it for later statements, and Within's error
	// matches it. Statements run after the transaction ended autocommitted,
	// so the outcome is unknown. See "Repositories".
	ErrSessionEnded = errors.New("pgx transaction was ended by a repository")
)
