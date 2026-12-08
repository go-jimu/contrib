package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/message"
	"github.com/go-jimu/components/observe"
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
	if len(ops) != 1 || ops[0].op.Component != "message.kafka" || ops[0].op.Action != "publish" ||
		ops[0].op.Kind != string(testKind) || ops[0].op.ID != "msg-1" || ops[0].res.Outcome != observe.OutcomeSuccess {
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
			if ops[0].op.Component != "message.kafka" || ops[0].op.Action != "consume" ||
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
