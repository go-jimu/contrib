package kafka

import (
	"context"
	"errors"
	"time"

	"github.com/go-jimu/components/message"
)

// FailureAction is a FailurePolicy decision for one failed record.
type FailureAction int

const (
	// FailureActionDrop gives up on the record and commits its offset. See
	// "Recoverer".
	FailureActionDrop FailureAction = iota
	// FailureActionRetry handles the record again in place after the
	// WithRetryBackoff delay. See "Consumer failures".
	FailureActionRetry
	// FailureActionStop leaves the record uncommitted and makes Run return an
	// error matching ErrStopped and the failure's Err.
	FailureActionStop
)

// FailurePolicy decides each message-level Consumer failure. An unknown
// FailureAction counts as FailureActionDrop. See "Consumer failures",
// "Message handlers", and "Shutdown".
type FailurePolicy interface {
	Decide(context.Context, Error) FailureAction
}

// FailurePolicyFunc adapts a function into a FailurePolicy.
type FailurePolicyFunc func(context.Context, Error) FailureAction

// Decide calls f(ctx, failure).
func (f FailurePolicyFunc) Decide(ctx context.Context, failure Error) FailureAction {
	return f(ctx, failure)
}

// DropAndCommitPolicy drops every message-level failure. See "Recoverer".
func DropAndCommitPolicy() FailurePolicy {
	return FailurePolicyFunc(func(context.Context, Error) FailureAction {
		return FailureActionDrop
	})
}

// RetryConfig configures RetryPolicy's retry budget, as retry.Do's options
// in package github.com/go-jimu/components/retry do; see "Consumer failures"
// for choosing one.
type RetryConfig struct {
	// MaxAttempts is the number of attempts at a record, counting the first;
	// 0 or less means 3. UnlimitedAttempts overrides it.
	MaxAttempts int
	// UnlimitedAttempts lifts the attempt cap: Retryable failures are retried
	// until the record succeeds or MaxElapsed, when set, has passed.
	UnlimitedAttempts bool
	// MaxElapsed, when positive, caps the time from the record's
	// Error.FirstAttemptAt: a failure after it gets OnExhausted.
	MaxElapsed time.Duration
	// Retryable reports whether a failure may be retried; nil means
	// DefaultRetryable. See "Message handlers" for the errors it turns down.
	Retryable func(Error) bool
	// OnExhausted is the action for a failure that is not retryable or has
	// used the budget: FailureActionDrop (the zero value) or
	// FailureActionStop. FailureActionRetry counts as FailureActionDrop.
	OnExhausted FailureAction
}

// DefaultRetryable accepts StageHandle failures, ErrHandlerTimeout and
// ErrHandlerPanic included, unless the error matches ErrNonRetryable or
// message.ErrPermanent. It turns down decode and unhandled failures, which
// the same bytes and message handlers repeat.
func DefaultRetryable(failure Error) bool {
	return failure.Stage == StageHandle &&
		!errors.Is(failure.Err, ErrNonRetryable) &&
		!errors.Is(failure.Err, message.ErrPermanent)
}

// RetryPolicy retries Retryable failures in place until the record has had
// MaxAttempts attempts, or MaxElapsed has passed since its first attempt,
// whichever comes first, then applies OnExhausted. A failure that is not
// Retryable gets OnExhausted at once, without using the budget.
func RetryPolicy(cfg RetryConfig) FailurePolicy {
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.Retryable == nil {
		cfg.Retryable = DefaultRetryable
	}
	if cfg.OnExhausted != FailureActionStop {
		cfg.OnExhausted = FailureActionDrop
	}

	return FailurePolicyFunc(func(_ context.Context, failure Error) FailureAction {
		if cfg.Retryable(failure) && !cfg.exhausted(failure) {
			return FailureActionRetry
		}
		return cfg.OnExhausted
	})
}

// exhausted reports whether failure used the retry budget.
func (cfg RetryConfig) exhausted(failure Error) bool {
	if !cfg.UnlimitedAttempts && failure.Attempt >= cfg.MaxAttempts {
		return true
	}
	return cfg.MaxElapsed > 0 && !failure.FirstAttemptAt.IsZero() &&
		time.Since(failure.FirstAttemptAt) >= cfg.MaxElapsed
}
