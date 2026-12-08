package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/logging"
	"github.com/go-jimu/components/message"
	"github.com/go-jimu/components/observe"
	"github.com/twmb/franz-go/pkg/kgo"
)

type pollClient interface {
	Ping(context.Context) error
	PollRecords(context.Context, int) kgo.Fetches
	CommitRecords(context.Context, ...*kgo.Record) error
	SetOffsets(map[string]map[int32]kgo.EpochOffset)
	PauseFetchPartitions(map[string][]int32) map[string][]int32
	ResumeFetchPartitions(map[string][]int32)
	AllowRebalance()
	Close()
}

// Consumer consumes a consumer group, keeping each partition in order, and
// commits offsets. It implements message.Subscriber, lifecycle.Runner, and
// lifecycle.Readier. See Consumer failures, Recoverer, and Consumer offsets
// and rebalances in the package documentation.
type Consumer struct {
	dispatcher

	client        pollClient
	failurePolicy FailurePolicy
	gate          lifecycle.Gate

	mu    sync.Mutex
	heads map[topicPartition]*headState

	// rebalanceTimeout is the client's kgo.RebalanceTimeout; a batch that
	// uses half of it is logged as slow. 0 skips the check.
	rebalanceTimeout time.Duration
}

var (
	_ message.Subscriber = (*Consumer)(nil)
	_ lifecycle.Runner   = (*Consumer)(nil)
	_ lifecycle.Readier  = (*Consumer)(nil)
)

type topicPartition struct {
	topic     string
	partition int32
}

// headState tracks the failing record at the head of a partition. A partition
// handles its records in order and stops at a failure, so at most one record
// per partition has state; a different head offset means the record was
// settled elsewhere, as after a rebalance, and the state no longer applies.
type headState struct {
	offset          int64
	attempts        int
	recoverAttempts int
	recoverPending  bool
	failure         Error
}

// NewConsumer returns a Consumer for client, which needs kgo.ConsumerGroup,
// kgo.ConsumeTopics, kgo.DisableAutoCommit, and kgo.BlockRebalanceOnPoll.
// policy decides message-level failures, and WithPayloadResolver is required.
//
// It returns ErrNilFailurePolicy for a nil policy, ErrNoPayloadResolver
// without WithPayloadResolver, and an error matching ErrInvalidClient naming
// each missing client option. Run reports a nil client as ErrNilClient.
// NewConsumer starts nothing.
func NewConsumer(client *kgo.Client, policy FailurePolicy, opts ...Option) (*Consumer, error) {
	cfg := defaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var consumer pollClient
	var rebalanceTimeout time.Duration
	if client != nil {
		if err := validateGroupClient(client); err != nil {
			return nil, err
		}
		consumer = client
		group, _ := client.OptValue(kgo.ConsumerGroup).(string)
		cfg.logger = loggerOrDefault(cfg.logger).With(slog.String("consumer_group", group))
		rebalanceTimeout, _ = client.OptValue(kgo.RebalanceTimeout).(time.Duration)
	}
	c, err := newConsumer(consumer, policy, cfg)
	if err != nil {
		return nil, err
	}
	c.rebalanceTimeout = rebalanceTimeout
	return c, nil
}

func validateGroupClient(client *kgo.Client) error {
	var missing []string
	if group, _ := client.OptValue(kgo.ConsumerGroup).(string); group == "" {
		missing = append(missing, "kgo.ConsumerGroup")
	}
	if disabled, _ := client.OptValue(kgo.DisableAutoCommit).(bool); !disabled {
		missing = append(missing, "kgo.DisableAutoCommit")
	}
	if block, _ := client.OptValue(kgo.BlockRebalanceOnPoll).(bool); !block {
		missing = append(missing, "kgo.BlockRebalanceOnPoll")
	}
	if !consumesTopics(client) {
		missing = append(missing, "kgo.ConsumeTopics")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: missing %s", ErrInvalidClient, strings.Join(missing, ", "))
	}
	return nil
}

// consumesTopics reports whether client was given kgo.ConsumeTopics.
// OptValue returns the topics as a map[string]*regexp.Regexp, as of franz-go
// v1.22.2 and its master branch, although its doc comment says []string; the
// slice case keeps the check working should the code follow the doc.
func consumesTopics(client *kgo.Client) bool {
	switch topics := client.OptValue(kgo.ConsumeTopics).(type) {
	case map[string]*regexp.Regexp:
		return len(topics) > 0
	case []string:
		return len(topics) > 0
	default:
		return false
	}
}

func newConsumer(client pollClient, policy FailurePolicy, cfg config) (*Consumer, error) {
	if policy == nil {
		return nil, ErrNilFailurePolicy
	}
	if cfg.payloadResolver == nil {
		return nil, ErrNoPayloadResolver
	}
	return &Consumer{
		dispatcher:    newDispatcher(cfg),
		client:        client,
		failurePolicy: policy,
		heads:         make(map[topicPartition]*headState),
	}, nil
}

// Close closes the franz-go client when WithCloseClient(true) was set, and
// does nothing otherwise. Call it after Run has returned.
func (c *Consumer) Close() {
	if c.cfg.closeClient && c.client != nil {
		c.client.Close()
	}
}

// Run reaches a broker, then consumes batches until Shutdown or the end of
// ctx drains it, and returns nil. It returns an error when the consumer
// cannot continue: ErrNilClient, lifecycle.ErrAlreadyRunning, an error
// matching ErrUnreachable when no broker answers before it serves, a poll
// error that stops it, an error matching ErrCommitFailed, or one matching
// ErrStopped when the FailurePolicy chose FailureActionStop. Call Run from
// one goroutine only, and once per client. See Readiness, Consumer offsets
// and rebalances, Poll errors, and Shutdown in the package documentation.
func (c *Consumer) Run(ctx context.Context) error {
	if c.client == nil {
		return ErrNilClient
	}
	stop, ctx, end, err := c.gate.Begin(ctx)
	if err != nil {
		if errors.Is(err, lifecycle.ErrStopped) {
			return nil
		}
		return err
	}
	defer end()
	if serving, err := c.setUp(stop, c.client, &c.gate); !serving {
		if err != nil {
			c.log.LogAttrs(ctx, slog.LevelError, "kafka consumer stopped", logging.Error(err))
		}
		return err
	}
	timers := newResumeTracker(c.cfg.afterFunc)
	defer timers.stopAll()
	c.log.LogAttrs(ctx, slog.LevelInfo, "kafka consumer started")
	for {
		shutdown, err := c.pollOnce(stop, ctx, timers)
		if err != nil {
			c.log.LogAttrs(ctx, slog.LevelError, "kafka consumer stopped", logging.Error(err))
			return err
		}
		if shutdown {
			c.log.LogAttrs(ctx, slog.LevelInfo, "kafka consumer stopped")
			return nil
		}
	}
}

// resumeTracker tracks pending partition-resume timers for one Consumer.Run
// call and cancels them before Run returns so a timer cannot call
// ResumeFetchPartitions after the caller closes the client.
type resumeTracker struct {
	afterFunc func(time.Duration, func()) func() bool

	mu     sync.Mutex
	closed bool
	next   uint64
	stops  map[uint64]func() bool
}

func newResumeTracker(afterFunc func(time.Duration, func()) func() bool) *resumeTracker {
	return &resumeTracker{
		afterFunc: afterFunc,
		stops:     make(map[uint64]func() bool),
	}
}

func (t *resumeTracker) schedule(delay time.Duration, fn func()) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	id := t.next
	t.next++
	stopFn := t.afterFunc(delay, func() {
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			return
		}
		delete(t.stops, id)
		t.mu.Unlock()
		fn()
	})
	if stopFn != nil {
		t.stops[id] = stopFn
	}
	t.mu.Unlock()
}

func (t *resumeTracker) stopAll() {
	t.mu.Lock()
	t.closed = true
	stops := t.stops
	t.stops = nil
	t.mu.Unlock()
	for _, stop := range stops {
		stop()
	}
}

// Shutdown stops Run gracefully: Run polls no more, each partition stops
// before its next record, and the running handlers finish on a ctx that
// Shutdown does not cancel. It returns nil once Run has returned. When ctx
// ends first, it cancels the handlers' ctx and returns ctx.Err() without
// waiting. Shutdown before Run makes Run return nil at once. See Shutdown in
// the package documentation.
func (c *Consumer) Shutdown(ctx context.Context) error {
	return c.gate.Shutdown(ctx)
}

// Ready implements lifecycle.Readier: it returns a channel closed once Run
// has reached a broker and starts polling. See Readiness in the package
// documentation.
func (c *Consumer) Ready() <-chan struct{} {
	return c.gate.Ready()
}

// pollOnce handles one poll and reports whether stop has ended. ctx, the
// force ctx, bounds the handlers. It always lets the group rebalance before
// it returns, after the batch is committed and rewound. Records polled when
// stop has already ended are rewound by processBatch, not dropped.
func (c *Consumer) pollOnce(stop, ctx context.Context, timers *resumeTracker) (bool, error) {
	fetches := c.client.PollRecords(stop, c.cfg.maxPollRecords)
	defer c.client.AllowRebalance()

	pollErr := c.pollError(stop, fetches)
	if batches := splitByPartition(fetches); len(batches) > 0 {
		if err := c.processBatch(stop, ctx, batches, timers); err != nil {
			return true, err
		}
	} else if pollErr != nil && stop.Err() == nil {
		return true, pollErr
	}
	return stop.Err() != nil, nil
}

type partitionBatch struct {
	tp      topicPartition
	records []*kgo.Record
}

func splitByPartition(fetches kgo.Fetches) []partitionBatch {
	var batches []partitionBatch
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		batches = append(batches, partitionBatch{
			tp:      topicPartition{topic: p.Topic, partition: p.Partition},
			records: p.Records,
		})
	})
	return batches
}

// partitionResult is the outcome of one partition's share of a batch.
type partitionResult struct {
	// done is the last record handled to completion, in an unbroken run from
	// the start of the batch; nil when the first record is not done.
	done *kgo.Record
	// next is the first record not done; nil when all are done.
	next *kgo.Record
	// delay pauses the partition before next is handled again; 0 means no
	// pause.
	delay time.Duration
	// err stops Run.
	err error
	// settled counts the records up to and including done.
	settled int
}

func (c *Consumer) processBatch(stop, ctx context.Context, batches []partitionBatch, timers *resumeTracker) error {
	start := time.Now()
	results := make([]partitionResult, len(batches))
	var stopping atomic.Bool
	var wg sync.WaitGroup
	for i, batch := range batches {
		wg.Go(func() {
			results[i] = c.processPartition(stop, ctx, batch, &stopping)
		})
	}
	wg.Wait()

	err := c.settleBatch(stop, ctx, batches, results, timers)
	c.logBatch(ctx, batches, results, time.Since(start))
	return err
}

// logBatch leaves a debug summary of a batch, and warns when it used half of
// the rebalance timeout: the group drops a member that holds a rebalance
// past it.
func (c *Consumer) logBatch(ctx context.Context, batches []partitionBatch, results []partitionResult, elapsed time.Duration) {
	records, settled := 0, 0
	for i, batch := range batches {
		records += len(batch.records)
		settled += results[i].settled
	}
	c.log.LogAttrs(ctx, slog.LevelDebug, "kafka batch handled",
		slog.Int("batch_records", records),
		slog.Int("batch_partitions", len(batches)),
		slog.Int("committed_records", settled),
		millis(elapsed),
	)
	if c.rebalanceTimeout > 0 && elapsed > c.rebalanceTimeout/2 {
		c.log.LogAttrs(ctx, slog.LevelWarn, "kafka batch slow",
			millis(elapsed),
			durationMillis("rebalance_timeout_ms", c.rebalanceTimeout),
			slog.Int("batch_records", records),
		)
	}
}

func (c *Consumer) processPartition(stop, ctx context.Context, batch partitionBatch, stopping *atomic.Bool) partitionResult {
	var result partitionResult
	for _, record := range batch.records {
		if stop.Err() != nil || stopping.Load() {
			result.next = record
			return result
		}
		outcome := c.processRecord(ctx, batch.tp, record)
		switch outcome.kind {
		case outcomeDone:
			result.done = record
			result.settled++
			continue
		case outcomeStop:
			stopping.Store(true)
			result.err = outcome.err
		}
		result.next = record
		result.delay = outcome.delay
		return result
	}
	return result
}

// settleBatch commits the handled prefix of every partition, then rewinds and
// pauses the partitions with records left. It runs before AllowRebalance, so
// the partitions are still assigned.
func (c *Consumer) settleBatch(stop, ctx context.Context, batches []partitionBatch, results []partitionResult, timers *resumeTracker) error {
	var (
		done     []*kgo.Record
		pause    = map[string][]int32{}
		rewind   = map[string]map[int32]kgo.EpochOffset{}
		resumes  []func()
		runErr   error
		hasPause bool
	)
	for i, result := range results {
		if result.done != nil {
			done = append(done, result.done)
		}
		if result.next != nil {
			tp := batches[i].tp
			if rewind[tp.topic] == nil {
				rewind[tp.topic] = map[int32]kgo.EpochOffset{}
			}
			rewind[tp.topic][tp.partition] = kgo.EpochOffset{
				Epoch:  result.next.LeaderEpoch,
				Offset: result.next.Offset,
			}
			if result.delay > 0 {
				hasPause = true
				pause[tp.topic] = append(pause[tp.topic], tp.partition)
				delay := result.delay
				rec := result.next
				resumes = append(resumes, func() {
					c.log.LogAttrs(ctx, slog.LevelDebug, "kafka partition paused",
						append(recordAttrs(rec), durationMillis("backoff_ms", delay))...)
					timers.schedule(delay, func() {
						c.client.ResumeFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
						c.log.LogAttrs(context.Background(), slog.LevelDebug, "kafka partition resumed",
							slog.String("kafka_topic", tp.topic), slog.Int("kafka_partition", int(tp.partition)))
					})
				})
			}
		}
		if runErr == nil && result.err != nil {
			runErr = result.err
		}
	}

	commitErr := c.commit(ctx, done)

	// When Run is exiting (shutdown, commit failure, or policy stop), rewind
	// offsets only without pausing or scheduling resume timers that would
	// outlive Run.
	exiting := stop.Err() != nil || commitErr != nil || runErr != nil

	// Pause before rewinding, so the client fetches nothing for a paused
	// partition from the rewound offset until its backoff ends.
	if hasPause && !exiting {
		c.client.PauseFetchPartitions(pause)
	}
	if len(rewind) > 0 {
		c.client.SetOffsets(rewind)
	}
	if !exiting {
		for _, resume := range resumes {
			resume()
		}
	}

	if commitErr != nil {
		return commitErr
	}
	return runErr
}

func (c *Consumer) commit(ctx context.Context, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}
	// Shutdown must not abort a commit, neither the last one nor one that is
	// in flight when ctx ends: the records are handled and must not be
	// handled again. The commit is bounded by its own timeout instead.
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.commitTimeout)
	defer cancel()
	if err := c.client.CommitRecords(commitCtx, records...); err != nil {
		wrappedErr := fmt.Errorf("%w: %w", ErrCommitFailed, err)
		c.observe(ctx, Error{Stage: StageCommit, Record: records[0], Err: wrappedErr})
		c.log.LogAttrs(ctx, slog.LevelError, "kafka commit failed",
			slog.Int("batch_partitions", len(records)), logging.Error(wrappedErr))
		return wrappedErr
	}
	return nil
}

type outcomeKind int

const (
	// outcomeDone: the record is settled and may be committed.
	outcomeDone outcomeKind = iota
	// outcomeLater: leave the record for a later poll, after delay.
	outcomeLater
	// outcomeStop: leave the record and stop Run with err.
	outcomeStop
)

type recordOutcome struct {
	kind  outcomeKind
	delay time.Duration
	err   error
}

// processRecord handles record and decides its outcome. ctx, Run's force ctx,
// tells a forced stop apart; the record's work and logs use its record ctx.
func (c *Consumer) processRecord(ctx context.Context, tp topicPartition, record *kgo.Record) recordOutcome {
	rctx := c.recordContext(ctx, record)
	head := c.head(tp, record.Offset)
	if head != nil && head.recoverPending {
		return c.observeRecover(ctx, rctx, record, tp, head, head.failure)
	}

	attempt := 1
	if head != nil {
		attempt = head.attempts + 1
	}
	startedAt := time.Now()
	obsCtx, end := observe.Start(rctx, c.cfg.observer, c.recordOperation(record, actionConsume, attempt))
	consumeEnded := false
	defer func() {
		if !consumeEnded {
			end(observe.Result{Outcome: observe.OutcomePanic, Duration: time.Since(startedAt), Final: true})
		}
	}()
	finishConsume := func(res observe.Result) {
		if !consumeEnded {
			consumeEnded = true
			res.Duration = time.Since(startedAt)
			end(res)
		}
	}

	msg, stage, err := c.dispatch(ctx, obsCtx, record, c.cfg.handlerTimeout)
	if err == nil {
		if head != nil {
			c.clearHead(tp)
		}
		finishConsume(observe.Result{Outcome: observe.OutcomeSuccess})
		return recordOutcome{kind: outcomeDone}
	}

	// Once the stop is forced, by Shutdown's ctx ending, leave the
	// record undecided and uncommitted so Kafka redelivers it: the failure
	// may stem from the ended ctx. A failure during a graceful Shutdown is
	// decided as usual.
	if ctx.Err() != nil {
		finishConsume(observe.Result{Outcome: observe.OutcomeDropped, Err: ctx.Err()})
		return recordOutcome{kind: outcomeLater}
	}

	if head == nil {
		head = c.newHead(tp, record.Offset)
	}
	head.attempts++
	failure := Error{
		Stage:   stage,
		Record:  record,
		Message: msg,
		Err:     err,
		Attempt: head.attempts,
	}
	action := c.failurePolicy.Decide(obsCtx, failure)
	if action != FailureActionRetry && action != FailureActionStop {
		action = FailureActionDrop
	}
	failure.Final = action != FailureActionRetry
	c.observe(obsCtx, failure)

	switch action {
	case FailureActionRetry:
		delay := c.backoff(head.attempts)
		c.log.LogAttrs(obsCtx, slog.LevelWarn, "kafka message retrying",
			append(failureAttrs(failure), durationMillis("backoff_ms", delay))...)
		finishConsume(observe.Result{Outcome: outcomeForRetryFailure(err), Err: err})
		return recordOutcome{kind: outcomeLater, delay: delay}
	case FailureActionStop:
		c.log.LogAttrs(obsCtx, slog.LevelError, "kafka message stopping consumer", failureAttrs(failure)...)
		finishConsume(observe.Result{
			Outcome: outcomeForFinalFailure(err, observe.OutcomeError),
			Err:     err,
			Final:   true,
		})
		return recordOutcome{kind: outcomeStop, err: fmt.Errorf("%w: %w", ErrStopped, err)}
	default:
		// End the consume observation before running the Recoverer so consume
		// duration excludes recovery I/O and attempt 1 of recovery emits its
		// own "recover" observation.
		finishConsume(observe.Result{
			Outcome: outcomeForFinalFailure(err, observe.OutcomeDropped),
			Err:     err,
			Final:   true,
		})
		return c.observeRecover(ctx, rctx, record, tp, head, failure)
	}
}

func (c *Consumer) observeRecover(ctx, rctx context.Context, record *kgo.Record, tp topicPartition, head *headState, failure Error) recordOutcome {
	if c.cfg.recoverer == nil {
		c.log.LogAttrs(rctx, slog.LevelError, "kafka message dropped", failureAttrs(failure)...)
		c.clearHead(tp)
		return recordOutcome{kind: outcomeDone}
	}
	startedAt := time.Now()
	obsCtx, end := observe.Start(rctx, c.cfg.observer, c.recordOperation(record, actionRecover, head.recoverAttempts+1))
	ended := false
	defer func() {
		if !ended {
			end(observe.Result{Outcome: observe.OutcomePanic, Duration: time.Since(startedAt), Final: true})
		}
	}()
	outcome, recErr := c.recover(ctx, obsCtx, tp, head, failure)
	ended = true
	switch {
	case outcome.kind == outcomeDone:
		end(observe.Result{Outcome: observe.OutcomeSuccess, Duration: time.Since(startedAt)})
	case ctx.Err() != nil:
		end(observe.Result{Outcome: observe.OutcomeDropped, Err: ctx.Err(), Duration: time.Since(startedAt)})
	default:
		end(observe.Result{Outcome: observe.OutcomeRetried, Err: recErr, Duration: time.Since(startedAt)})
	}
	return outcome
}

// recover hands a dropped record to the Recoverer, if any. The record is done
// only when the Recoverer returns nil. ctx is Run's force ctx and rctx the
// record ctx, as in processRecord.
func (c *Consumer) recover(ctx, rctx context.Context, tp topicPartition, head *headState, failure Error) (recordOutcome, error) {
	if c.cfg.recoverer == nil {
		c.log.LogAttrs(rctx, slog.LevelError, "kafka message dropped", failureAttrs(failure)...)
		c.clearHead(tp)
		return recordOutcome{kind: outcomeDone}, nil
	}
	err := c.cfg.recoverer(rctx, failure)
	if err == nil {
		c.log.LogAttrs(rctx, slog.LevelWarn, "kafka message recovered", failureAttrs(failure)...)
		c.clearHead(tp)
		return recordOutcome{kind: outcomeDone}, nil
	}
	head.recoverPending = true
	head.failure = failure
	if ctx.Err() != nil {
		return recordOutcome{kind: outcomeLater}, err
	}
	head.recoverAttempts++
	wrapped := fmt.Errorf("%w: %w", ErrRecoverFailed, err)
	recoverFailure := Error{
		Stage:   StageRecover,
		Record:  failure.Record,
		Message: failure.Message,
		Err:     wrapped,
		Attempt: head.recoverAttempts,
	}
	c.observe(rctx, recoverFailure)
	delay := c.backoff(head.recoverAttempts)
	c.log.LogAttrs(rctx, slog.LevelWarn, "kafka recoverer failed",
		append(failureAttrs(recoverFailure), durationMillis("backoff_ms", delay))...)
	return recordOutcome{kind: outcomeLater, delay: delay}, wrapped
}

func (c *Consumer) backoff(attempt int) time.Duration {
	delay := c.cfg.retryBackoff.Next(attempt)
	if delay <= 0 {
		// A partition must still be rewound and refetched; a zero delay
		// pauses for no time.
		return time.Nanosecond
	}
	return delay
}

// head returns the state of the failing record at offset, or nil when the
// partition has none for it.
func (c *Consumer) head(tp topicPartition, offset int64) *headState {
	c.mu.Lock()
	defer c.mu.Unlock()
	head := c.heads[tp]
	if head == nil {
		return nil
	}
	if head.offset != offset {
		delete(c.heads, tp)
		return nil
	}
	return head
}

func (c *Consumer) newHead(tp topicPartition, offset int64) *headState {
	c.mu.Lock()
	defer c.mu.Unlock()
	head := &headState{offset: offset}
	c.heads[tp] = head
	return head
}

func (c *Consumer) clearHead(tp topicPartition) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.heads, tp)
}
