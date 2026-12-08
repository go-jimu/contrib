package xorm

import "errors"

// Errors returned by this package. Compare with errors.Is.
var (
	// ErrNilEngine means New was given a nil *xorm.Engine.
	ErrNilEngine = errors.New("xorm engine is nil")

	// ErrSessionEnded means a repository ended the transaction's session
	// through Close, Commit, or Rollback. See "Repositories".
	ErrSessionEnded = errors.New("xorm transaction session was ended by a repository")

	// errCommitNotSent means Commit found the ctx of Within ended and rolled
	// back instead of sending COMMIT.
	errCommitNotSent = errors.New("xorm transaction rolled back: ctx ended before COMMIT")
)
