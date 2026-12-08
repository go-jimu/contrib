package kafka

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-jimu/components/message"
)

// Intent (A9): the default classification retries only failures a retry can
// fix, and the budget counts every attempt and the time since the first:
// within both it retries, past either it gives up, and UnlimitedAttempts
// leaves only the time.
func TestRetryPolicyDecisionTable(t *testing.T) {
	transient := errors.New("database unavailable")
	recently, longAgo := time.Now(), time.Now().Add(-2*time.Hour)
	tests := []struct {
		name    string
		cfg     RetryConfig
		failure Error
		want    FailureAction
	}{
		{"handler error, first attempt", RetryConfig{}, Error{Stage: StageHandle, Err: transient, Attempt: 1}, FailureActionRetry},
		{"handler error, below max", RetryConfig{}, Error{Stage: StageHandle, Err: transient, Attempt: 2}, FailureActionRetry},
		{"handler error, at default max 3", RetryConfig{}, Error{Stage: StageHandle, Err: transient, Attempt: 3}, FailureActionDrop},
		{"handler timeout retries", RetryConfig{}, Error{Stage: StageHandle, Err: fmt.Errorf("%w after 1s", ErrHandlerTimeout), Attempt: 1}, FailureActionRetry},
		{"handler panic retries", RetryConfig{}, Error{Stage: StageHandle, Err: &PanicError{Value: "boom"}, Attempt: 1}, FailureActionRetry},
		{"non-retryable handler error", RetryConfig{}, Error{Stage: StageHandle, Err: NonRetryable(transient), Attempt: 1}, FailureActionDrop},
		{"message.ErrPermanent handler error", RetryConfig{}, Error{Stage: StageHandle, Err: fmt.Errorf("%w: email is required", message.ErrPermanent), Attempt: 1}, FailureActionDrop},
		{"decode failure", RetryConfig{}, Error{Stage: StageDecode, Err: ErrNoKind, Attempt: 1}, FailureActionDrop},
		{"unhandled kind", RetryConfig{}, Error{Stage: StageUnhandled, Err: message.ErrUnhandledKind, Attempt: 1}, FailureActionDrop},
		{"exhausted with stop", RetryConfig{MaxAttempts: 2, OnExhausted: FailureActionStop}, Error{Stage: StageHandle, Err: transient, Attempt: 2}, FailureActionStop},
		{"non-retryable with stop", RetryConfig{OnExhausted: FailureActionStop}, Error{Stage: StageDecode, Err: ErrNoKind, Attempt: 1}, FailureActionStop},
		{"OnExhausted retry counts as drop", RetryConfig{MaxAttempts: 1, OnExhausted: FailureActionRetry}, Error{Stage: StageHandle, Err: transient, Attempt: 1}, FailureActionDrop},
		{"custom retryable", RetryConfig{Retryable: func(Error) bool { return true }}, Error{Stage: StageDecode, Err: ErrNoKind, Attempt: 1}, FailureActionRetry},
		{"unlimited retries at a high attempt", RetryConfig{UnlimitedAttempts: true, MaxAttempts: 2}, Error{Stage: StageHandle, Err: transient, Attempt: 1000, FirstAttemptAt: longAgo}, FailureActionRetry},
		{"unlimited still turns down non-retryable", RetryConfig{UnlimitedAttempts: true, OnExhausted: FailureActionStop}, Error{Stage: StageHandle, Err: NonRetryable(transient), Attempt: 1}, FailureActionStop},
		{"within MaxElapsed retries", RetryConfig{UnlimitedAttempts: true, MaxElapsed: time.Hour}, Error{Stage: StageHandle, Err: transient, Attempt: 50, FirstAttemptAt: recently}, FailureActionRetry},
		{"past MaxElapsed gives up", RetryConfig{UnlimitedAttempts: true, MaxElapsed: time.Hour}, Error{Stage: StageHandle, Err: transient, Attempt: 2, FirstAttemptAt: longAgo}, FailureActionDrop},
		{"MaxAttempts before MaxElapsed gives up", RetryConfig{MaxElapsed: time.Hour}, Error{Stage: StageHandle, Err: transient, Attempt: 3, FirstAttemptAt: recently}, FailureActionDrop},
		{"MaxElapsed before MaxAttempts gives up", RetryConfig{MaxAttempts: 10, MaxElapsed: time.Hour}, Error{Stage: StageHandle, Err: transient, Attempt: 2, FirstAttemptAt: longAgo}, FailureActionDrop},
		{"MaxElapsed ignores a zero FirstAttemptAt", RetryConfig{UnlimitedAttempts: true, MaxElapsed: time.Hour}, Error{Stage: StageHandle, Err: transient, Attempt: 2}, FailureActionRetry},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := RetryPolicy(tt.cfg).Decide(context.Background(), tt.failure); got != tt.want {
				t.Fatalf("Decide = %v, want %v", got, tt.want)
			}
		})
	}
}

// Intent: the share consumer's default policy classifies like RetryPolicy: a
// handler error marked permanent, by either marker, is rejected rather than
// released for redelivery.
func TestReleaseOrRejectPolicyRejectsPermanentFailures(t *testing.T) {
	transient := errors.New("database unavailable")
	tests := []struct {
		name string
		err  error
		want ShareAction
	}{
		{"transient", transient, ShareActionRelease},
		{"NonRetryable", NonRetryable(transient), ShareActionReject},
		{"message.ErrPermanent", fmt.Errorf("%w: email is required", message.ErrPermanent), ShareActionReject},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ReleaseOrRejectPolicy().Decide(context.Background(), Error{Stage: StageHandle, Err: tt.err, Attempt: 1})
			if got != tt.want {
				t.Fatalf("Decide = %v, want %v", got, tt.want)
			}
		})
	}
}

// Intent: DropAndCommitPolicy never retries.
func TestDropAndCommitPolicyDrops(t *testing.T) {
	got := DropAndCommitPolicy().Decide(context.Background(), Error{Stage: StageHandle, Err: errors.New("x"), Attempt: 1})
	if got != FailureActionDrop {
		t.Fatalf("Decide = %v, want drop", got)
	}
}

// Intent: the default backoff returns jittered exponential delays in [0, 1m]
// without overflowing for large attempts.
func TestDefaultRetryBackoffBounds(t *testing.T) {
	b := defaultConfig().retryBackoff
	for _, attempt := range []int{0, 1, 2, 3, 6, 7, 8, 1000} {
		got := b.Next(attempt)
		if got < 0 || got > time.Minute {
			t.Errorf("default backoff Next(%d) = %v, want in [0, 1m]", attempt, got)
		}
	}
}

// Intent: NonRetryable marks an error, for this package and provider-neutral
// policies alike, without hiding it.
func TestNonRetryable(t *testing.T) {
	if NonRetryable(nil) != nil {
		t.Fatal("NonRetryable(nil) != nil")
	}
	cause := errors.New("order does not exist")
	err := NonRetryable(cause)
	if !errors.Is(err, ErrNonRetryable) || !errors.Is(err, message.ErrPermanent) || !errors.Is(err, cause) {
		t.Fatalf("%v does not match ErrNonRetryable, message.ErrPermanent, and its cause", err)
	}
	if err.Error() != cause.Error() {
		t.Fatalf("Error() = %q, want %q", err.Error(), cause.Error())
	}
}
