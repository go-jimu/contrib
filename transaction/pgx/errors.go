package pgx

import "errors"

// Errors returned by this package. Compare with errors.Is.
var (
	// ErrNilPool means New was given a nil *pgxpool.Pool.
	ErrNilPool = errors.New("pgx pool is nil")

	// ErrSessionEnded means a repository ran COMMIT or ROLLBACK through its
	// Executor. See "Repositories".
	ErrSessionEnded = errors.New("pgx transaction was ended by a repository")

	// errClosedBeforeCommit means the connection closed before COMMIT. See
	// "Commit errors".
	errClosedBeforeCommit = errors.New("pgx connection closed before COMMIT")
)
