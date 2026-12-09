package kafka

import (
	"errors"
	"fmt"
	"time"

	"github.com/go-jimu/components/message"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Stage names the step of record processing where a failure happened.
type Stage string

const (
	// StagePoll is a fetch error from a poll. See "Poll errors".
	StagePoll Stage = "poll"
	// StageDecode is a failure to turn a record into a message.Message:
	// missing kind, unresolvable payload, or a payload that does not
	// unmarshal.
	StageDecode Stage = "decode"
	// StageUnhandled is a decoded message whose Kind has no subscribed
	// message handler; Err matches message.ErrUnhandledKind.
	StageUnhandled Stage = "unhandled"
	// StageHandle is an error returned by a message.Handler, or a message
	// handler panic recovered as a *PanicError.
	StageHandle Stage = "handle"
	// StageRecover is an error returned by the Recoverer; Err matches
	// ErrRecoverFailed. See "Recoverer".
	StageRecover Stage = "recover"
	// StageCommit is a failure to commit the source offset, or a
	// ShareConsumer's failure to flush its acknowledgements, whose Error has
	// no Record.
	StageCommit Stage = "commit"
)

// Error describes one consumer failure for the policies, the Recoverer, and
// the ErrorObserver; it does not implement error. Record is the source
// record, nil for StagePoll; Message is the decoded message, zero before
// decoding succeeds; Err is the cause.
//
// Attempt counts the failed attempts at this record, from 1: for the
// Consumer, those in this process while the record heads its partition (see
// "Consumer failures"); for the ShareConsumer, the broker's delivery count.
// FirstAttemptAt is when the Consumer started its first attempt at handling
// the record in this process, which RetryConfig.MaxElapsed measures from; it
// is zero for the ShareConsumer and for StagePoll and StageCommit. Final
// reports that no attempt follows: the policy chose to drop, stop, or
// reject, or released the record on its last allowed delivery. The policies
// see Final false, as they decide it.
type Error struct {
	Stage          Stage
	Record         *kgo.Record
	Message        message.Message
	Err            error
	Attempt        int
	FirstAttemptAt time.Time
	Final          bool
}

// Errors of this package. See "Errors".
var (
	// ErrNilClient means a constructor received a nil client; Publish and Run
	// return it.
	ErrNilClient = errors.New("kafka client is nil")
	// ErrNilRecord means a failure carried no source record.
	ErrNilRecord = errors.New("kafka record is nil")
	// ErrNilPayload means Publish received a message without a payload, or a
	// payload resolver returned nil.
	ErrNilPayload = errors.New("message payload is nil")
	// ErrNoTopic means a topic resolver returned "".
	ErrNoTopic = errors.New("kafka topic is empty")
	// ErrNoKind means a consumed record has no message kind header, or the
	// KindResolver returned "".
	ErrNoKind = errors.New("message kind is empty")
	// ErrNoPayloadResolver means NewConsumer or NewShareConsumer was called
	// without WithPayloadResolver.
	ErrNoPayloadResolver = errors.New("payload resolver is not configured")
	// ErrNilFailurePolicy means NewConsumer or NewShareConsumer received a nil
	// policy.
	ErrNilFailurePolicy = errors.New("kafka failure policy is nil")
	// ErrInvalidClient means NewConsumer or NewShareConsumer received a
	// client without the options it requires; the error names them.
	ErrInvalidClient = errors.New("kafka client is not configured for this consumer")
	// ErrStopped wraps the failure for which the FailurePolicy chose
	// FailureActionStop. Run returns it.
	ErrStopped = errors.New("consumer stopped by failure policy")
	// ErrHandlerTimeout means a message handler did not return within the
	// WithHandlerTimeout duration, a StageHandle failure.
	ErrHandlerTimeout = errors.New("message handler timed out")
	// ErrNonRetryable matches an error wrapped with NonRetryable.
	ErrNonRetryable = errors.New("non-retryable failure")
	// ErrRecoverFailed wraps an error returned by the Recoverer.
	ErrRecoverFailed = errors.New("recover failed")
	// ErrUnreachable wraps the error of reaching the brokers before Run
	// serves. Run returns it. See "Readiness".
	ErrUnreachable = errors.New("kafka brokers unreachable")
	// ErrCommitFailed wraps an offset commit failure. Run returns it.
	ErrCommitFailed = errors.New("commit failed")
	// ErrHandlerPanic matches a *PanicError, a recovered message handler panic.
	ErrHandlerPanic = errors.New("message handler panicked")
)

// PanicError is the Error.Err of a recovered message handler panic: Value
// is what the message handler passed to panic, and Stack the goroutine stack
// at the panic. It matches ErrHandlerPanic and, when Value is an error, that
// error too. Error omits the stack.
type PanicError struct {
	Value any
	Stack []byte
}

// Error returns "message handler panicked: " followed by Value.
func (e *PanicError) Error() string {
	return fmt.Sprintf("%v: %v", ErrHandlerPanic, e.Value)
}

// Unwrap returns ErrHandlerPanic and, when Value is an error, Value.
func (e *PanicError) Unwrap() []error {
	if err, ok := e.Value.(error); ok {
		return []error{ErrHandlerPanic, err}
	}
	return []error{ErrHandlerPanic}
}

// NonRetryable marks err as a failure a retry cannot fix. The result matches
// ErrNonRetryable, message.ErrPermanent, and err; NonRetryable(nil) returns
// nil. See "Message handlers".
func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return &nonRetryableError{err: err}
}

type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string {
	return e.err.Error()
}

func (e *nonRetryableError) Unwrap() []error {
	return []error{ErrNonRetryable, message.ErrPermanent, e.err}
}
