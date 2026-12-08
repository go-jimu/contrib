package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/message"
	"github.com/go-jimu/components/observe"
	"github.com/go-jimu/components/retry"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type observedOp struct {
	op  observe.Operation
	res observe.Result
}

type recordingObserver struct {
	mu      sync.Mutex
	records []observedOp
	tag     string
}

type obsSpanKey struct{}

func (o *recordingObserver) Start(ctx context.Context, op observe.Operation) (context.Context, func(observe.Result)) {
	if o.tag != "" {
		ctx = context.WithValue(ctx, obsSpanKey{}, o.tag)
	}
	return ctx, func(res observe.Result) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.records = append(o.records, observedOp{op: op, res: res})
	}
}

func (o *recordingObserver) all() []observedOp {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]observedOp(nil), o.records...)
}

func testPropagator() observe.Propagator {
	return observe.NewPropagator(
		func(ctx context.Context, c observe.Carrier) {
			if v, ok := ctx.Value(traceKey{}).(string); ok && v != "" {
				c.Set("traceparent", v)
			}
			if span, ok := ctx.Value(obsSpanKey{}).(string); ok && span != "" {
				c.Set("x-span", span)
			}
			// Attempt to overwrite reserved and explicit headers; publisher must protect them.
			c.Set("jimu-message-id", "bad-id")
			c.Set("trace_id", "overwritten")
		},
		func(ctx context.Context, c observe.Carrier) context.Context {
			if v := c.Get("traceparent"); v != "" {
				return context.WithValue(ctx, traceKey{}, v)
			}
			return ctx
		},
	)
}

// Intent: Publisher with WithObserver and WithPropagator starts an observation
// before injecting headers (so child spans propagate), never overwrites
// explicit or reserved headers, and records success/error outcomes.
func TestPublisherPropagatorAndObserver(t *testing.T) {
	obs := &recordingObserver{tag: "pub-span-1"}
	client := &fakeProducerClient{}
	cfg := defaultConfig()
	WithObserver(obs)(&cfg)
	WithPropagator(testPropagator())(&cfg)
	pub := newPublisher(client, cfg)

	ctx := context.WithValue(t.Context(), traceKey{}, "00-abc-def-01")
	if err := pub.Publish(ctx, newTestMessage(t, testKind)); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	if len(client.records) != 1 {
		t.Fatalf("records = %d, want 1", len(client.records))
	}
	hdrs := client.records[0].Headers
	if got := headerValue(hdrs, "traceparent"); got != "00-abc-def-01" {
		t.Fatalf("traceparent = %q, want 00-abc-def-01", got)
	}
	if got := headerValue(hdrs, "x-span"); got != "pub-span-1" {
		t.Fatalf("x-span = %q, want pub-span-1 (observer span should propagate)", got)
	}
	if got := headerValue(hdrs, "trace_id"); got != "trace-1" {
		t.Fatalf("explicit trace_id = %q, want trace-1 preserved", got)
	}
	if got := headerValue(hdrs, cfg.headerNames.MessageID); got != "msg-1" {
		t.Fatalf("reserved message id = %q, want msg-1 preserved", got)
	}

	ops := obs.all()
	if len(ops) != 1 || ops[0].op.Component != observe.ComponentMessage || ops[0].op.Action != "publish" ||
		ops[0].op.Role != observe.RoleProducer ||
		ops[0].op.Kind != string(testKind) || ops[0].op.ID != "msg-1" ||
		ops[0].op.Queue != string(testKind) || ops[0].res.Outcome != observe.OutcomeSuccess {
		t.Fatalf("observed publish = %+v", ops)
	}
}

// Intent: Consumer extracts trace metadata via WithPropagator from record
// headers before handling, policy evaluation, and observation, and reports
// canonical observe.Outcome values across success, retry, permanent, and panic.
func TestConsumerPropagatorAndObserverOutcomes(t *testing.T) {
	tests := []struct {
		name        string
		policy      FailurePolicy
		handler     func(context.Context, message.Message) error
		wantOutcome observe.Outcome
		wantFinal   bool
	}{
		{
			name:        "success",
			policy:      DropAndCommitPolicy(),
			handler:     func(context.Context, message.Message) error { return nil },
			wantOutcome: observe.OutcomeSuccess,
			wantFinal:   false,
		},
		{
			name:        "retry",
			policy:      RetryPolicy(RetryConfig{MaxAttempts: 3}),
			handler:     func(context.Context, message.Message) error { return errors.New("temp") },
			wantOutcome: observe.OutcomeRetried,
			wantFinal:   false,
		},
		{
			name:        "permanent",
			policy:      RetryPolicy(RetryConfig{MaxAttempts: 3}),
			handler:     func(context.Context, message.Message) error { return fmt.Errorf("%w: bad", message.ErrPermanent) },
			wantOutcome: observe.OutcomePermanent,
			wantFinal:   true,
		},
		{
			name:        "panic",
			policy:      DropAndCommitPolicy(),
			handler:     func(context.Context, message.Message) error { panic("kaboom") },
			wantOutcome: observe.OutcomePanic,
			wantFinal:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obs := &recordingObserver{}
			h := newHarness(t, tt.policy, WithPropagator(testPropagator()), WithObserver(obs))
			rec := testRecord(t, h.consumer.cfg, 0, 0)
			rec.Headers = appendHeader(rec.Headers, "traceparent", "00-trace-"+tt.name)
			h.queue(fetchOf(rec))

			var seenTrace any
			h.subscribe(func(ctx context.Context, msg message.Message) error {
				seenTrace = ctx.Value(traceKey{})
				return tt.handler(ctx, msg)
			})
			if err := h.run(); err != nil {
				t.Fatalf("Run: %v", err)
			}
			if seenTrace != "00-trace-"+tt.name {
				t.Fatalf("handler trace = %v, want 00-trace-%s", seenTrace, tt.name)
			}
			ops := obs.all()
			if len(ops) != 1 {
				t.Fatalf("observed count = %d, want 1", len(ops))
			}
			if ops[0].op.Component != observe.ComponentMessage || ops[0].op.Action != "consume" ||
				ops[0].op.Role != observe.RoleConsumer ||
				ops[0].op.Kind != string(testKind) || ops[0].op.Queue != testTopic || ops[0].op.Attempt != 1 {
				t.Fatalf("op = %+v", ops[0].op)
			}
			if ops[0].res.Outcome != tt.wantOutcome || ops[0].res.Final != tt.wantFinal {
				t.Fatalf("result = %+v, want outcome=%s final=%v", ops[0].res, tt.wantOutcome, tt.wantFinal)
			}
		})
	}
}

// Intent: ShareConsumer extracts trace metadata via WithPropagator and reports
// canonical observe.Outcome values for accept, release, and reject.
func TestShareConsumerPropagatorAndObserver(t *testing.T) {
	obs := &recordingObserver{}
	h := newShareHarness(t, ReleaseOrRejectPolicy(), WithPropagator(testPropagator()), WithObserver(obs))
	rec := testRecord(t, h.consumer.cfg, 0, 0)
	rec.Headers = appendHeader(rec.Headers, "traceparent", "00-share-trace")
	h.client.fetches = []kgo.Fetches{fetchOf(rec)}

	var seenTrace any
	h.subscribe(func(ctx context.Context, _ message.Message) error {
		seenTrace = ctx.Value(traceKey{})
		return fmt.Errorf("%w: invalid", message.ErrPermanent)
	})
	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if seenTrace != "00-share-trace" {
		t.Fatalf("share handler trace = %v, want 00-share-trace", seenTrace)
	}
	ops := obs.all()
	if len(ops) != 1 || ops[0].res.Outcome != observe.OutcomePermanent || !ops[0].res.Final {
		t.Fatalf("observed share = %+v, want permanent final", ops)
	}
}

// Intent: Consumer and ShareConsumer satisfy lifecycle.Runner and integrate
// cleanly with lifecycle.Group.AddRunner.
func TestConsumersIntegrateWithLifecycleGroup(t *testing.T) {
	ch := gracefulHarness(t, DropAndCommitPolicy())
	sh := gracefulShareHarness(t, ReleaseOrRejectPolicy())

	chStop := make(chan context.Context, 1)
	chPolled := make(chan struct{})
	ch.client.polled = chStop
	ch.client.pollHooks[1] = func() {
		stopCtx := <-chStop
		close(chPolled)
		<-stopCtx.Done()
	}

	shStop := make(chan context.Context, 1)
	shPolled := make(chan struct{})
	sh.client.polled = shStop
	sh.client.pollHooks[1] = func() {
		stopCtx := <-shStop
		close(shPolled)
		<-stopCtx.Done()
	}

	group := lifecycle.NewGroup(lifecycle.WithShutdownTimeout(5 * time.Second))
	if err := group.AddRunner("consumer", ch.consumer); err != nil {
		t.Fatalf("AddRunner(consumer): %v", err)
	}
	if err := group.AddRunner("share-consumer", sh.consumer); err != nil {
		t.Fatalf("AddRunner(share-consumer): %v", err)
	}
	if err := group.Start(t.Context()); err != nil {
		t.Fatalf("group.Start: %v", err)
	}
	receive(t, chPolled, "consumer poll")
	receive(t, shPolled, "share consumer poll")

	if err := group.Shutdown(t.Context()); err != nil {
		t.Fatalf("group.Shutdown: %v", err)
	}
}

// Intent: First recovery attempt emits its own "recover" observation (Attempt 1)
// after the "consume" observation has already ended.
func TestConsumerObservesFirstRecoverAttempt(t *testing.T) {
	obs := &recordingObserver{}
	var recoverCalls int
	h := newHarness(t, DropAndCommitPolicy(),
		WithObserver(obs),
		WithRecoverer(func(context.Context, Error) error {
			recoverCalls++
			return nil
		}),
	)
	h.queue(fetchOf(testRecord(t, h.consumer.cfg, 0, 0)))
	h.subscribe(func(context.Context, message.Message) error { return errors.New("boom") })

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if recoverCalls != 1 {
		t.Fatalf("recoverCalls = %d, want 1", recoverCalls)
	}
	ops := obs.all()
	if len(ops) != 2 {
		t.Fatalf("observed count = %d, want 2 (consume + recover): %+v", len(ops), ops)
	}
	if ops[0].op.Action != "consume" || ops[0].res.Outcome != observe.OutcomeDropped || !ops[0].res.Final {
		t.Fatalf("ops[0] = %+v, want consume dropped final", ops[0])
	}
	if ops[1].op.Action != "recover" || ops[1].op.Role != observe.RoleInternal || ops[1].op.Attempt != 1 || ops[1].res.Outcome != observe.OutcomeSuccess {
		t.Fatalf("ops[1] = %+v, want recover attempt 1 success", ops[1])
	}
}

// Intent: Pending resume timers are canceled when Consumer.Run exits so a timer
// firing afterwards never calls ResumeFetchPartitions on a closed client.
func TestConsumerStopsResumeTimersOnExit(t *testing.T) {
	h := newHarness(t, RetryPolicy(RetryConfig{MaxAttempts: 3}))
	h.queue(fetchOf(testRecord(t, h.consumer.cfg, 0, 0)))
	h.subscribe(func(context.Context, message.Message) error { return errors.New("temp") })

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !h.resumes.stopped(0) {
		t.Fatalf("expected resume timer 0 to be stopped on Run exit")
	}
	// Even if a racy timer callback executes after stopAll, it must not resume partitions.
	h.resumes.fire(t, 0)
	h.client.mu.Lock()
	events := append([]string(nil), h.client.events...)
	h.client.mu.Unlock()
	for _, ev := range events {
		if strings.HasPrefix(ev, "resume:") {
			t.Fatalf("ResumeFetchPartitions called after Run exit: %v", events)
		}
	}
}

// Intent: ShareConsumer normalizes unknown ShareAction before setting Final,
// and reports OutcomePanic on both non-final and final delivery-limit releases.
func TestShareConsumerUnknownActionAndPanicOutcome(t *testing.T) {
	t.Run("unknown ShareAction normalizes to non-final release", func(t *testing.T) {
		obs := &recordingObserver{}
		var observedFailure Error
		h := newShareHarness(t, ShareFailurePolicyFunc(func(context.Context, Error) ShareAction {
			return ShareAction(99)
		}),
			WithObserver(obs),
			WithDeliveryLimit(5),
			WithErrorObserver(func(_ context.Context, f Error) { observedFailure = f }),
		)
		h.client.fetches = []kgo.Fetches{fetchOf(testRecord(t, h.consumer.cfg, 0, 0))}
		h.subscribe(func(context.Context, message.Message) error { return errors.New("temp") })
		if err := h.run(); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if observedFailure.Final {
			t.Fatalf("unknown ShareAction on attempt 1 of 5 marked Final=true")
		}
		ops := obs.all()
		if len(ops) != 1 || ops[0].res.Outcome != observe.OutcomeRetried || ops[0].res.Final {
			t.Fatalf("ops = %+v, want retried non-final", ops)
		}
	})

	t.Run("panic on final release reports OutcomePanic", func(t *testing.T) {
		obs := &recordingObserver{}
		h := newShareHarness(t, ReleaseOrRejectPolicy(),
			WithObserver(obs),
			WithDeliveryLimit(1),
		)
		h.client.fetches = []kgo.Fetches{fetchOf(testRecord(t, h.consumer.cfg, 0, 0))}
		h.subscribe(func(context.Context, message.Message) error { panic("boom") })
		if err := h.run(); err != nil {
			t.Fatalf("Run: %v", err)
		}
		ops := obs.all()
		if len(ops) != 1 || ops[0].res.Outcome != observe.OutcomePanic || !ops[0].res.Final {
			t.Fatalf("ops = %+v, want panic final", ops)
		}
	})
}

type mutatingProducerClient struct {
	mu      sync.Mutex
	calls   int
	records []*kgo.Record
	errFn   func(call int) error
}

func (c *mutatingProducerClient) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	rec := rs[0]
	c.records = append(c.records, rec)
	// Simulate franz-go / kotel mutating record in place.
	rec.Partition = 7
	rec.Offset = -1
	rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: "hook-injected", Value: []byte("1")})
	return kgo.ProduceResults{{Record: rec, Err: c.errFn(c.calls)}}
}

// Intent: Publish clones the record per retry attempt (preventing in-place
// franz-go mutations from leaking across retries), does not retry non-retriable
// broker errors or ErrClientClosed, and WithPublishRetry(1, nil) disables retries.
func TestPublisherRetryClonesRecordAndSkipsPermanentErrors(t *testing.T) {
	t.Run("retry clones record", func(t *testing.T) {
		client := &mutatingProducerClient{
			errFn: func(call int) error {
				if call == 1 {
					return errors.New("transient")
				}
				return nil
			},
		}
		cfg := defaultConfig()
		WithPublishRetry(3, retry.Constant(retry.ConstantConfig{}))(&cfg)
		pub := newPublisher(client, cfg)
		if err := pub.Publish(t.Context(), newTestMessage(t, testKind)); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if client.calls != 2 {
			t.Fatalf("calls = %d, want 2", client.calls)
		}
		if client.records[0] == client.records[1] {
			t.Fatalf("retry reused the same *kgo.Record pointer")
		}
		// Attempt 2 must not carry the hook-injected header from attempt 1.
		hookCount := 0
		for _, h := range client.records[1].Headers {
			if h.Key == "hook-injected" {
				hookCount++
			}
		}
		if hookCount != 1 {
			t.Fatalf("attempt 2 hook-injected header count = %d, want 1 (not duplicated from attempt 1)", hookCount)
		}
	})

	t.Run("non-retriable kerr and ErrClientClosed stop immediately", func(t *testing.T) {
		for _, nonRetriable := range []error{kgo.ErrClientClosed, kerr.MessageTooLarge} {
			client := &mutatingProducerClient{errFn: func(int) error { return nonRetriable }}
			cfg := defaultConfig()
			WithPublishRetry(3, retry.Constant(retry.ConstantConfig{}))(&cfg)
			pub := newPublisher(client, cfg)
			if err := pub.Publish(t.Context(), newTestMessage(t, testKind)); !errors.Is(err, nonRetriable) {
				t.Fatalf("Publish(%v) = %v", nonRetriable, err)
			}
			if client.calls != 1 {
				t.Fatalf("Publish(%v) calls = %d, want 1", nonRetriable, client.calls)
			}
		}
	})

	t.Run("WithPublishRetry <= 1 disables earlier retry config", func(t *testing.T) {
		cfg := defaultConfig()
		WithPublishRetry(3, retry.Constant(retry.ConstantConfig{}))(&cfg)
		WithPublishRetry(1, nil)(&cfg)
		if cfg.publishRetry.maxAttempts != 1 {
			t.Fatalf("maxAttempts = %d, want 1", cfg.publishRetry.maxAttempts)
		}
	})
}
