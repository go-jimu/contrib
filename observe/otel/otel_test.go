package otel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-jimu/components/logging"
	"github.com/go-jimu/components/observe"
	"github.com/go-jimu/components/task"
	otelobs "github.com/go-jimu/contrib/observe/otel"
	gootel "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func newTestTracerProvider(t *testing.T) (*sdktrace.TracerProvider, *tracetest.InMemoryExporter) {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() {
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown tracer provider: %v", err)
		}
	})
	return tp, exp
}

func newTestMeterProvider(t *testing.T) (*sdkmetric.MeterProvider, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown meter provider: %v", err)
		}
	})
	return mp, reader
}

func attrMap(attrs []attribute.KeyValue) map[string]attribute.Value {
	m := make(map[string]attribute.Value, len(attrs))
	for _, kv := range attrs {
		m[string(kv.Key)] = kv.Value
	}
	return m
}

func setMap(s attribute.Set) map[string]attribute.Value {
	return attrMap(s.ToSlice())
}

func TestNewPropagatorRoundTrip(t *testing.T) {
	tp, _ := newTestTracerProvider(t)
	prop := otelobs.NewPropagator(propagation.TraceContext{})

	ctx, span := tp.Tracer("test").Start(t.Context(), "root")
	wantSC := span.SpanContext()
	defer span.End()

	carrier := observe.Carrier{}
	observe.Inject(ctx, prop, carrier)

	if carrier.Get("traceparent") == "" {
		t.Fatalf("expected non-empty traceparent header, got carrier=%v", carrier)
	}

	extracted := observe.Extract(t.Context(), prop, carrier)
	gotSC := trace.SpanContextFromContext(extracted)
	if !gotSC.IsValid() {
		t.Fatalf("expected valid extracted SpanContext")
	}
	if gotSC.TraceID() != wantSC.TraceID() {
		t.Fatalf("TraceID = %s, want %s", gotSC.TraceID(), wantSC.TraceID())
	}
	if gotSC.SpanID() != wantSC.SpanID() {
		t.Fatalf("SpanID = %s, want %s", gotSC.SpanID(), wantSC.SpanID())
	}
	if !gotSC.IsRemote() {
		t.Fatalf("expected extracted SpanContext to be marked remote")
	}
}

func TestNewPropagatorNilAndGlobalFallback(t *testing.T) {
	prev := gootel.GetTextMapPropagator()
	gootel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		gootel.SetTextMapPropagator(prev)
	})

	tp, _ := newTestTracerProvider(t)
	prop := otelobs.NewPropagator(nil)

	// Nil ctx and nil/empty carrier must not panic.
	prop.Inject(nil, observe.Carrier{}) //nolint:staticcheck // testing nil context resilience
	prop.Inject(t.Context(), nil)
	if got := prop.Extract(nil, nil); got == nil { //nolint:staticcheck // testing nil context resilience
		t.Fatalf("Extract(nil, nil) returned nil context")
	}
	base := t.Context()
	if got := prop.Extract(base, observe.Carrier{}); got != base {
		t.Fatalf("Extract with empty carrier should return original context")
	}

	ctx, span := tp.Tracer("test").Start(t.Context(), "global")
	wantTraceID := span.SpanContext().TraceID()
	defer span.End()

	carrier := observe.Carrier{}
	prop.Inject(ctx, carrier)
	extracted := prop.Extract(t.Context(), carrier)
	if got := trace.SpanContextFromContext(extracted).TraceID(); got != wantTraceID {
		t.Fatalf("global fallback TraceID = %s, want %s", got, wantTraceID)
	}
}

func TestNewTraceObserverSpanNamesKindsAndOptions(t *testing.T) {
	tp, exp := newTestTracerProvider(t)

	t.Run("default span names and kinds", func(t *testing.T) {
		exp.Reset()
		obs := otelobs.NewTraceObserver(tp, nil)

		cases := []struct {
			op       observe.Operation
			wantName string
			wantKind trace.SpanKind
		}{
			{op: observe.Operation{Component: "message", Action: "publish", Role: observe.RoleProducer}, wantName: "message.publish", wantKind: trace.SpanKindProducer},
			{op: observe.Operation{Component: "message", Action: "handle", Role: observe.RoleConsumer}, wantName: "message.handle", wantKind: trace.SpanKindConsumer},
			{op: observe.Operation{Component: "task", Action: "handle", Role: observe.RoleConsumer}, wantName: "task.handle", wantKind: trace.SpanKindConsumer},
			{op: observe.Operation{Component: "event.outbox", Action: "handle", Role: observe.RoleConsumer}, wantName: "event.outbox.handle", wantKind: trace.SpanKindConsumer},
			// The Action no longer decides the kind: event.inmem runs its
			// handlers in the dispatching process, so neither is a boundary.
			{op: observe.Operation{Component: "event.inmem", Action: "dispatch"}, wantName: "event.inmem.dispatch", wantKind: trace.SpanKindInternal},
			{op: observe.Operation{Component: "event.inmem", Action: "handle"}, wantName: "event.inmem.handle", wantKind: trace.SpanKindInternal},
			{op: observe.Operation{Component: "event.outbox", Action: "retry"}, wantName: "event.outbox.retry", wantKind: trace.SpanKindInternal},
			{op: observe.Operation{Component: "idempotency", Action: "execute"}, wantName: "idempotency.execute", wantKind: trace.SpanKindInternal},
			{op: observe.Operation{Component: "custom", Role: observe.Role(9)}, wantName: "custom", wantKind: trace.SpanKindInternal},
			{op: observe.Operation{Action: "complete"}, wantName: "complete", wantKind: trace.SpanKindInternal},
			{op: observe.Operation{}, wantName: "operation", wantKind: trace.SpanKindInternal},
		}

		for _, tc := range cases {
			_, end := obs.Start(t.Context(), tc.op)
			end(observe.Result{Outcome: observe.OutcomeSuccess})
		}

		spans := exp.GetSpans()
		if len(spans) != len(cases) {
			t.Fatalf("ended spans = %d, want %d", len(spans), len(cases))
		}
		for i, tc := range cases {
			if spans[i].Name != tc.wantName {
				t.Errorf("case %d: Name = %q, want %q", i, spans[i].Name, tc.wantName)
			}
			if spans[i].SpanKind != tc.wantKind {
				t.Errorf("case %d: SpanKind = %v, want %v", i, spans[i].SpanKind, tc.wantKind)
			}
			if spans[i].InstrumentationScope.Name != otelobs.DefaultInstrumentationName {
				t.Errorf("case %d: Scope = %q, want %q", i, spans[i].InstrumentationScope.Name, otelobs.DefaultInstrumentationName)
			}
		}
	})

	t.Run("custom options and empty fallbacks", func(t *testing.T) {
		exp.Reset()
		obs := otelobs.NewTraceObserver(
			tp,
			otelobs.WithTracerName(""),
			otelobs.WithTracerName("custom.tracer"),
			otelobs.WithTracerOptions(trace.WithInstrumentationVersion("1.2.3")),
			otelobs.WithSpanName(nil),
			otelobs.WithSpanName(func(op observe.Operation) string {
				if op.Kind != "" {
					return op.Component + ":" + op.Kind
				}
				return "" // triggers fallback to defaultSpanName
			}),
			otelobs.WithSpanKind(nil),
			otelobs.WithSpanKind(func(observe.Operation) trace.SpanKind {
				return trace.SpanKindClient
			}),
		)

		_, end1 := obs.Start(t.Context(), observe.Operation{Component: "task", Action: "handle", Kind: "email.send"})
		end1(observe.Result{Outcome: observe.OutcomeSuccess})

		_, end2 := obs.Start(t.Context(), observe.Operation{Component: "task", Action: "handle"})
		end2(observe.Result{Outcome: observe.OutcomeSuccess})

		spans := exp.GetSpans()
		if len(spans) != 2 {
			t.Fatalf("ended spans = %d, want 2", len(spans))
		}
		if spans[0].Name != "task:email.send" {
			t.Errorf("span[0].Name = %q, want task:email.send", spans[0].Name)
		}
		if spans[1].Name != "task.handle" {
			t.Errorf("span[1].Name = %q, want fallback task.handle", spans[1].Name)
		}
		if spans[0].SpanKind != trace.SpanKindClient {
			t.Errorf("span[0].SpanKind = %v, want Client", spans[0].SpanKind)
		}
		if spans[0].InstrumentationScope.Name != "custom.tracer" || spans[0].InstrumentationScope.Version != "1.2.3" {
			t.Errorf("InstrumentationScope = %+v, want custom.tracer v1.2.3", spans[0].InstrumentationScope)
		}
	})
}

func TestNewTraceObserverComponentAttributes(t *testing.T) {
	tp, exp := newTestTracerProvider(t)
	obs := otelobs.NewTraceObserver(tp)

	cases := []struct {
		name string
		op   observe.Operation
		want map[string]any
	}{
		{
			name: "event.outbox",
			op: observe.Operation{
				Component: "event.outbox",
				Action:    "handle",
				Kind:      "order.created",
				Key:       "order-1",
				ID:        "rec-1",
				Handler:   "billing",
				Attempt:   2,
			},
			want: map[string]any{
				observe.AttrComponent:    "event.outbox",
				observe.AttrOperation:    "handle",
				observe.AttrEventKind:    "order.created",
				observe.AttrEventKey:     "order-1",
				observe.AttrRecordID:     "rec-1",
				observe.AttrEventHandler: "billing",
				observe.AttrAttempt:      int64(2),
			},
		},
		{
			name: "message.inbox",
			op: observe.Operation{
				Component: "message.inbox",
				Action:    "handle",
				Kind:      "payment.settled",
				Key:       "pay-1",
				ID:        "msg-1",
				Handler:   "ledger-consumer",
			},
			want: map[string]any{
				observe.AttrComponent:   "message.inbox",
				observe.AttrOperation:   "handle",
				observe.AttrMessageKind: "payment.settled",
				observe.AttrMessageKey:  "pay-1",
				observe.AttrMessageID:   "msg-1",
				observe.AttrConsumer:    "ledger-consumer",
			},
		},
		{
			name: "message",
			op: observe.Operation{
				Component: "message",
				Action:    "consume",
				Kind:      "order.paid",
				Key:       "order-9",
				ID:        "msg-9",
				Handler:   "billing",
				Queue:     "orders",
			},
			want: map[string]any{
				observe.AttrComponent:   "message",
				observe.AttrOperation:   "consume",
				observe.AttrMessageKind: "order.paid",
				observe.AttrMessageKey:  "order-9",
				observe.AttrMessageID:   "msg-9",
				observe.AttrConsumer:    "billing",
				observe.AttrQueue:       "orders",
			},
		},
		{
			name: "task",
			op: observe.Operation{
				Component: "task",
				Action:    "handle",
				Kind:      "report.build",
				ID:        "task-42",
				Queue:     "critical",
				Attempt:   3,
			},
			want: map[string]any{
				observe.AttrComponent: "task",
				observe.AttrOperation: "handle",
				observe.AttrTaskKind:  "report.build",
				observe.AttrTaskID:    "task-42",
				observe.AttrQueue:     "critical",
				observe.AttrAttempt:   int64(3),
			},
		},
		{
			name: "idempotency",
			op: observe.Operation{
				Component: "idempotency",
				Action:    "execute",
				Key:       "idem-key-1",
				Scope:     "checkout",
			},
			want: map[string]any{
				observe.AttrComponent:      "idempotency",
				observe.AttrOperation:      "execute",
				observe.AttrIdempotencyKey: "idem-key-1",
				observe.AttrScope:          "checkout",
			},
		},
		{
			name: "unlisted component",
			op: observe.Operation{
				Component: "billing.sync",
				Action:    "run",
				Kind:      "invoice",
				Key:       "inv-1",
				ID:        "job-1",
				Handler:   "nightly",
			},
			want: map[string]any{
				observe.AttrComponent: "billing.sync",
				observe.AttrOperation: "run",
				observe.AttrKind:      "invoice",
				observe.AttrKey:       "inv-1",
				observe.AttrID:        "job-1",
				observe.AttrHandler:   "nightly",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exp.Reset()
			_, end := obs.Start(t.Context(), tc.op)
			end(observe.Result{Outcome: observe.OutcomeSuccess})

			spans := exp.GetSpans()
			if len(spans) != 1 {
				t.Fatalf("ended spans = %d, want 1", len(spans))
			}
			got := attrMap(spans[0].Attributes)
			for k, wantVal := range tc.want {
				v, ok := got[k]
				if !ok {
					t.Errorf("missing attribute %q in %v", k, got)
					continue
				}
				if v.AsInterface() != wantVal {
					t.Errorf("attr[%q] = %#v, want %#v", k, v.AsInterface(), wantVal)
				}
			}
		})
	}
}

func TestNewTraceObserverOutcomesIdempotencyAndNesting(t *testing.T) {
	tp, exp := newTestTracerProvider(t)
	obs := otelobs.NewTraceObserver(tp)

	boom := errors.New("boom")

	cases := []struct {
		name           string
		res            observe.Result
		wantStatusCode codes.Code
		wantStatusDesc string
		wantFinal      bool
		wantEventCount int
	}{
		{
			name:           "success",
			res:            observe.Result{Outcome: observe.OutcomeSuccess},
			wantStatusCode: codes.Unset,
		},
		{
			name:           "duplicate",
			res:            observe.Result{Outcome: observe.OutcomeDuplicate},
			wantStatusCode: codes.Unset,
		},
		{
			name:           "retried with error",
			res:            observe.Result{Outcome: observe.OutcomeRetried, Err: boom},
			wantStatusCode: codes.Error,
			wantStatusDesc: "boom",
			wantEventCount: 1,
		},
		{
			name:           "permanent final failure",
			res:            observe.Result{Outcome: observe.OutcomePermanent, Err: boom, Final: true},
			wantStatusCode: codes.Error,
			wantStatusDesc: "boom",
			wantFinal:      true,
			wantEventCount: 1,
		},
		{
			name:           "panic without error",
			res:            observe.Result{Outcome: observe.OutcomePanic, Final: true},
			wantStatusCode: codes.Error,
			wantStatusDesc: string(observe.OutcomePanic),
			wantFinal:      true,
		},
		{
			name:           "lease lost",
			res:            observe.Result{Outcome: observe.OutcomeLeaseLost, Err: boom},
			wantStatusCode: codes.Error,
			wantStatusDesc: "boom",
			wantEventCount: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exp.Reset()
			_, end := obs.Start(t.Context(), observe.Operation{Component: "task", Action: "handle"})
			end(tc.res)
			// Calling end a second time must be a no-op.
			end(observe.Result{Outcome: observe.OutcomeError, Err: errors.New("second")})

			spans := exp.GetSpans()
			if len(spans) != 1 {
				t.Fatalf("ended spans = %d, want 1", len(spans))
			}
			sp := spans[0]
			if sp.Status.Code != tc.wantStatusCode || sp.Status.Description != tc.wantStatusDesc {
				t.Errorf("Status = (%v, %q), want (%v, %q)", sp.Status.Code, sp.Status.Description, tc.wantStatusCode, tc.wantStatusDesc)
			}
			if len(sp.Events) != tc.wantEventCount {
				t.Errorf("events = %d, want %d", len(sp.Events), tc.wantEventCount)
			}
			attrs := attrMap(sp.Attributes)
			if got := attrs[observe.AttrOutcome].AsString(); got != string(tc.res.Outcome) {
				t.Errorf("outcome = %q, want %q", got, tc.res.Outcome)
			}
			_, hasFinal := attrs[observe.AttrFinal]
			if hasFinal != tc.wantFinal {
				t.Errorf("hasFinal = %v, want %v", hasFinal, tc.wantFinal)
			}
		})
	}

	t.Run("nested spans and nil context", func(t *testing.T) {
		exp.Reset()
		parentCtx, endParent := obs.Start(nil, observe.Operation{Component: "event.inmem", Action: "dispatch"}) //nolint:staticcheck // testing nil context resilience
		_, endChild := obs.Start(parentCtx, observe.Operation{Component: "event.inmem", Action: "handle"})
		endChild(observe.Result{Outcome: observe.OutcomeSuccess})
		endParent(observe.Result{Outcome: observe.OutcomeSuccess})

		spans := exp.GetSpans()
		if len(spans) != 2 {
			t.Fatalf("ended spans = %d, want 2", len(spans))
		}
		child, parent := spans[0], spans[1]
		if child.Parent.SpanID() != parent.SpanContext.SpanID() {
			t.Errorf("child.Parent.SpanID = %s, want %s", child.Parent.SpanID(), parent.SpanContext.SpanID())
		}
		if child.SpanContext.TraceID() != parent.SpanContext.TraceID() {
			t.Errorf("child.TraceID = %s, want %s", child.SpanContext.TraceID(), parent.SpanContext.TraceID())
		}
	})
}

func TestNewTraceObserverGlobalFallback(t *testing.T) {
	tp, exp := newTestTracerProvider(t)
	prev := gootel.GetTracerProvider()
	gootel.SetTracerProvider(tp)
	t.Cleanup(func() {
		gootel.SetTracerProvider(prev)
	})

	obs := otelobs.NewTraceObserver(nil)
	_, end := obs.Start(t.Context(), observe.Operation{Component: "task", Action: "handle"})
	end(observe.Result{Outcome: observe.OutcomeSuccess})

	if got := len(exp.GetSpans()); got != 1 {
		t.Fatalf("global TracerProvider fallback spans = %d, want 1", got)
	}
}

func TestNewMetricObserverRecordsBoundedAttributes(t *testing.T) {
	mp, reader := newTestMeterProvider(t)
	obs, err := otelobs.NewMetricObserver(mp, nil)
	if err != nil {
		t.Fatalf("NewMetricObserver: %v", err)
	}

	// Emit two operations with different high-cardinality ID/Key/Attempt values;
	// they must aggregate into the same metric time series.
	for i, id := range []string{"rec-1", "rec-2"} {
		_, end := obs.Start(t.Context(), observe.Operation{
			Component: "event.outbox",
			Action:    "handle",
			Role:      observe.RoleConsumer,
			Kind:      "order.created",
			Key:       "order-" + id,
			ID:        id,
			Handler:   "billing",
			Attempt:   i + 1,
		})
		end(observe.Result{
			Outcome:  observe.OutcomeSuccess,
			Duration: 150 * time.Millisecond,
		})
		// Second end call must be ignored.
		end(observe.Result{Outcome: observe.OutcomeError})
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	metricsByName := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		if sm.Scope.Name != otelobs.DefaultInstrumentationName {
			t.Errorf("Scope.Name = %q, want %q", sm.Scope.Name, otelobs.DefaultInstrumentationName)
		}
		for _, m := range sm.Metrics {
			metricsByName[m.Name] = m
		}
	}

	totalMetric, ok := metricsByName[otelobs.DefaultMetricPrefix+".total"]
	if !ok {
		t.Fatalf("missing metric %s.total", otelobs.DefaultMetricPrefix)
	}
	if totalMetric.Unit != "{operation}" {
		t.Errorf("total.Unit = %q, want {operation}", totalMetric.Unit)
	}
	sum, ok := totalMetric.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("total.Data type = %T, want metricdata.Sum[int64]", totalMetric.Data)
	}
	if len(sum.DataPoints) != 1 {
		t.Fatalf("expected high-cardinality fields excluded so 1 series exists, got %d", len(sum.DataPoints))
	}
	dp := sum.DataPoints[0]
	if dp.Value != 2 {
		t.Errorf("counter value = %d, want 2", dp.Value)
	}

	attrs := setMap(dp.Attributes)
	wantAttrs := map[string]any{
		observe.AttrComponent:    "event.outbox",
		observe.AttrOperation:    "handle",
		observe.AttrOutcome:      string(observe.OutcomeSuccess),
		observe.AttrFinal:        false,
		observe.AttrEventKind:    "order.created",
		observe.AttrEventHandler: "billing",
	}
	for k, wantVal := range wantAttrs {
		got, exists := attrs[k]
		if !exists || got.AsInterface() != wantVal {
			t.Errorf("metric attr[%q] = %v (exists=%v), want %#v", k, got.AsInterface(), exists, wantVal)
		}
	}
	if len(attrs) != len(wantAttrs) {
		t.Errorf("metric attrs = %v, want only %v", attrs, wantAttrs)
	}
	for _, forbidden := range []string{
		observe.AttrRecordID,
		observe.AttrEventKey,
		observe.AttrAttempt,
		observe.AttrID,
		observe.AttrKey,
	} {
		if _, exists := attrs[forbidden]; exists {
			t.Errorf("forbidden high-cardinality attribute %q leaked onto metric", forbidden)
		}
	}

	durMetric, ok := metricsByName[otelobs.DefaultMetricPrefix+".duration"]
	if !ok {
		t.Fatalf("missing metric %s.duration", otelobs.DefaultMetricPrefix)
	}
	if durMetric.Unit != "s" {
		t.Errorf("duration.Unit = %q, want s", durMetric.Unit)
	}
	hist, ok := durMetric.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("duration.Data type = %T, want metricdata.Histogram[float64]", durMetric.Data)
	}
	if len(hist.DataPoints) != 1 {
		t.Fatalf("duration series = %d, want 1", len(hist.DataPoints))
	}
	if hist.DataPoints[0].Count != 2 {
		t.Errorf("histogram count = %d, want 2", hist.DataPoints[0].Count)
	}
	if hist.DataPoints[0].Sum < 0.299 || hist.DataPoints[0].Sum > 0.301 {
		t.Errorf("histogram sum = %f, want ~0.3", hist.DataPoints[0].Sum)
	}
}

func TestNewMetricObserverOptionsFallbackAndErrors(t *testing.T) {
	t.Run("custom prefix, meter scope, zero duration fallback, and nil ctx", func(t *testing.T) {
		mp, reader := newTestMeterProvider(t)
		obs, err := otelobs.NewMetricObserver(
			mp,
			otelobs.WithMeterName(""),
			otelobs.WithMeterName("custom.meter"),
			otelobs.WithMeterOptions(metric.WithInstrumentationVersion("2.0.0")),
			otelobs.WithMetricPrefix(""),
			otelobs.WithMetricPrefix("app.op"),
		)
		if err != nil {
			t.Fatalf("NewMetricObserver: %v", err)
		}

		_, end := obs.Start(nil, observe.Operation{ //nolint:staticcheck // testing nil context resilience
			Component: "idempotency",
			Action:    "execute",
			Scope:     "orders",
			Queue:     "default",
		})
		time.Sleep(time.Millisecond)
		end(observe.Result{Outcome: observe.OutcomePermanent, Final: true})

		var rm metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &rm); err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if len(rm.ScopeMetrics) != 1 {
			t.Fatalf("ScopeMetrics = %d, want 1", len(rm.ScopeMetrics))
		}
		sm := rm.ScopeMetrics[0]
		if sm.Scope.Name != "custom.meter" || sm.Scope.Version != "2.0.0" {
			t.Errorf("Scope = %+v, want custom.meter v2.0.0", sm.Scope)
		}
		var sawTotal, sawDuration bool
		for _, m := range sm.Metrics {
			switch m.Name {
			case "app.op.total":
				sawTotal = true
				attrs := setMap(m.Data.(metricdata.Sum[int64]).DataPoints[0].Attributes)
				if attrs[observe.AttrScope].AsString() != "orders" || attrs[observe.AttrQueue].AsString() != "default" {
					t.Errorf("missing scope/queue attrs: %v", attrs)
				}
				if !attrs[observe.AttrFinal].AsBool() {
					t.Errorf("expected final=true")
				}
			case "app.op.duration":
				sawDuration = true
				dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
				if dp.Sum <= 0 {
					t.Errorf("expected positive fallback duration, got %f", dp.Sum)
				}
			}
		}
		if !sawTotal || !sawDuration {
			t.Fatalf("expected custom prefixed metrics, sawTotal=%v sawDuration=%v", sawTotal, sawDuration)
		}
	})

	t.Run("global MeterProvider fallback", func(t *testing.T) {
		mp, reader := newTestMeterProvider(t)
		prev := gootel.GetMeterProvider()
		gootel.SetMeterProvider(mp)
		t.Cleanup(func() {
			gootel.SetMeterProvider(prev)
		})

		obs, err := otelobs.NewMetricObserver(nil)
		if err != nil {
			t.Fatalf("NewMetricObserver(nil): %v", err)
		}
		_, end := obs.Start(t.Context(), observe.Operation{Component: "task", Action: "handle"})
		end(observe.Result{Outcome: observe.OutcomeSuccess})

		var rm metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &rm); err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if len(rm.ScopeMetrics) != 1 {
			t.Fatalf("expected metrics collected from global provider, got %d scopes", len(rm.ScopeMetrics))
		}
	})

	t.Run("instrument creation errors are wrapped", func(t *testing.T) {
		counterErr := errors.New("counter boom")
		if _, err := otelobs.NewMetricObserver(failingMeterProvider{counterErr: counterErr}); !errors.Is(err, counterErr) {
			t.Fatalf("NewMetricObserver counter error = %v, want %v", err, counterErr)
		}
		histErr := errors.New("histogram boom")
		if _, err := otelobs.NewMetricObserver(failingMeterProvider{histErr: histErr}); !errors.Is(err, histErr) {
			t.Fatalf("NewMetricObserver histogram error = %v, want %v", err, histErr)
		}
	})
}

type failingMeterProvider struct {
	noop.MeterProvider
	counterErr error
	histErr    error
}

func (p failingMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return failingMeter{counterErr: p.counterErr, histErr: p.histErr}
}

type failingMeter struct {
	noop.Meter
	counterErr error
	histErr    error
}

func (m failingMeter) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if m.counterErr != nil {
		return nil, m.counterErr
	}
	return noop.Int64Counter{}, nil
}

func (m failingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, m.histErr
}

func TestLogAttrs(t *testing.T) {
	tp, _ := newTestTracerProvider(t)

	// Direct nil guards must not panic.
	otelobs.LogAttrs(nil, nil) //nolint:staticcheck // testing nil context resilience
	otelobs.LogAttrs(t.Context(), nil)

	var buf bytes.Buffer
	handler := logging.NewHandler(
		slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}),
		logging.WithHandleFunc(otelobs.LogAttrs),
	)
	logger := slog.New(handler)

	// Without active span: no trace_id / span_id.
	logger.InfoContext(t.Context(), "no span")
	var withoutSpan map[string]any
	if err := json.Unmarshal(buf.Bytes(), &withoutSpan); err != nil {
		t.Fatalf("unmarshal log without span: %v", err)
	}
	if _, ok := withoutSpan["trace_id"]; ok {
		t.Errorf("unexpected trace_id without span: %v", withoutSpan)
	}
	if _, ok := withoutSpan["span_id"]; ok {
		t.Errorf("unexpected span_id without span: %v", withoutSpan)
	}

	// With active span: trace_id and span_id match span context.
	buf.Reset()
	ctx, span := tp.Tracer("test").Start(t.Context(), "work")
	wantSC := span.SpanContext()
	logger.InfoContext(ctx, "with span")
	span.End()

	var withSpan map[string]any
	if err := json.Unmarshal(buf.Bytes(), &withSpan); err != nil {
		t.Fatalf("unmarshal log with span: %v", err)
	}
	if got := withSpan["trace_id"]; got != wantSC.TraceID().String() {
		t.Errorf("trace_id = %v, want %s", got, wantSC.TraceID())
	}
	if got := withSpan["span_id"]; got != wantSC.SpanID().String() {
		t.Errorf("span_id = %v, want %s", got, wantSC.SpanID())
	}
}

func TestContinueTrace(t *testing.T) {
	type ctxKey string

	tp, _ := newTestTracerProvider(t)
	fromBase, cancel := context.WithCancel(context.WithValue(t.Context(), ctxKey("secret"), "from-only"))
	fromCtx, span := tp.Tracer("test").Start(fromBase, "origin")
	wantSC := span.SpanContext()
	span.End()
	cancel()

	base := context.WithValue(t.Context(), ctxKey("keep"), "base-val")
	continued := otelobs.ContinueTrace(base, fromCtx)

	if err := continued.Err(); err != nil {
		t.Fatalf("continued context must not inherit cancellation, got %v", err)
	}
	if got := continued.Value(ctxKey("secret")); got != nil {
		t.Fatalf("continued context leaked value from source: %v", got)
	}
	if got := continued.Value(ctxKey("keep")); got != "base-val" {
		t.Fatalf("continued context lost base value: %v", got)
	}
	gotSC := trace.SpanContextFromContext(continued)
	if gotSC.TraceID() != wantSC.TraceID() || gotSC.SpanID() != wantSC.SpanID() {
		t.Fatalf("SpanContext = (%s, %s), want (%s, %s)", gotSC.TraceID(), gotSC.SpanID(), wantSC.TraceID(), wantSC.SpanID())
	}

	// Edge cases: nil base, nil from, invalid span in from.
	if got := otelobs.ContinueTrace(nil, fromCtx); trace.SpanContextFromContext(got).TraceID() != wantSC.TraceID() { //nolint:staticcheck // testing nil context resilience
		t.Errorf("ContinueTrace(nil, from) failed to attach span context")
	}
	if got := otelobs.ContinueTrace(base, nil); got != base {
		t.Errorf("ContinueTrace(base, nil) should return base unchanged")
	}
	if got := otelobs.ContinueTrace(base, t.Context()); got != base {
		t.Errorf("ContinueTrace(base, no-span) should return base unchanged")
	}
}

func TestEndToEndTaskPropagationTracingMetricsAndLogging(t *testing.T) {
	tp, exp := newTestTracerProvider(t)
	mp, reader := newTestMeterProvider(t)

	prop := otelobs.NewPropagator(propagation.TraceContext{})
	traceObs := otelobs.NewTraceObserver(tp)
	metricObs, err := otelobs.NewMetricObserver(mp)
	if err != nil {
		t.Fatalf("NewMetricObserver: %v", err)
	}
	obs := observe.MultiObserver(traceObs, metricObs)

	var logBuf bytes.Buffer
	logger := slog.New(logging.NewHandler(
		slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}),
		logging.WithHandleFunc(otelobs.LogAttrs),
	))

	// Producer side: create a task with W3C traceparent injected from parent span.
	producerCtx, parentSpan := tp.Tracer("producer").Start(t.Context(), "http.request")
	parentSC := parentSpan.SpanContext()
	tsk, err := task.New(
		task.Definition{Kind: "email.send", Queue: "mail"},
		[]byte(`{"to":"a@example.com"}`),
		task.WithID("task-99"),
		task.WithTrace(producerCtx, prop),
	)
	if err != nil {
		t.Fatalf("task.New: %v", err)
	}
	parentSpan.End()

	// Consumer side: run on a brand-new context with Propagating -> Observing -> Logging.
	var handlerSC trace.SpanContext
	wrapped := task.ChainFunc(
		func(ctx context.Context, _ task.Task) error {
			handlerSC = trace.SpanContextFromContext(ctx)
			return nil
		},
		task.Propagating(prop),
		task.Observing(obs),
		task.Logging(logger),
	)
	if err := wrapped(t.Context(), tsk); err != nil {
		t.Fatalf("wrapped task handler: %v", err)
	}

	if handlerSC.TraceID() != parentSC.TraceID() {
		t.Fatalf("handler TraceID = %s, want parent TraceID %s", handlerSC.TraceID(), parentSC.TraceID())
	}
	if handlerSC.SpanID() == parentSC.SpanID() {
		t.Fatalf("expected child span ID different from parent span ID")
	}

	// Verify ended child span links back to parent span.
	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("ended spans = %d, want 2 (parent + task.handle)", len(spans))
	}
	taskSpan := spans[1]
	if taskSpan.Name != "task.handle" || taskSpan.SpanKind != trace.SpanKindConsumer {
		t.Errorf("taskSpan = (%q, %v), want (task.handle, Consumer)", taskSpan.Name, taskSpan.SpanKind)
	}
	if taskSpan.Parent.SpanID() != parentSC.SpanID() {
		t.Errorf("taskSpan.Parent.SpanID = %s, want %s", taskSpan.Parent.SpanID(), parentSC.SpanID())
	}

	// Verify metric was recorded without task_id or attempt, and with second-scale buckets.
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(rm.ScopeMetrics) != 1 || len(rm.ScopeMetrics[0].Metrics) != 2 {
		t.Fatalf("expected 2 metrics in 1 scope, got %+v", rm.ScopeMetrics)
	}
	for _, m := range rm.ScopeMetrics[0].Metrics {
		switch m.Name {
		case otelobs.DefaultMetricPrefix + ".total":
			dp := m.Data.(metricdata.Sum[int64]).DataPoints[0]
			attrs := setMap(dp.Attributes)
			if attrs[observe.AttrTaskKind].AsString() != "email.send" || attrs[observe.AttrQueue].AsString() != "mail" {
				t.Errorf("unexpected task metric attrs: %v", attrs)
			}
			if _, ok := attrs[observe.AttrTaskID]; ok {
				t.Errorf("task_id leaked onto metric: %v", attrs)
			}
			if _, ok := attrs[observe.AttrAttempt]; ok {
				t.Errorf("attempt leaked onto metric: %v", attrs)
			}
		case otelobs.DefaultMetricPrefix + ".duration":
			dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
			if len(dp.Bounds) == 0 || dp.Bounds[0] >= 1 {
				t.Errorf("expected second-scale histogram buckets, got %v", dp.Bounds)
			}
		}
	}

	// Verify structured logs carry the child span's trace_id and span_id.
	trimmed := bytes.TrimSpace(logBuf.Bytes())
	if len(trimmed) == 0 {
		t.Fatalf("expected slog output from task.Logging")
	}
	lines := bytes.Split(trimmed, []byte("\n"))
	for i, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal(line, &entry); err != nil {
			t.Fatalf("unmarshal log line %d: %v", i, err)
		}
		if entry["trace_id"] != parentSC.TraceID().String() {
			t.Errorf("log line %d trace_id = %v, want %s", i, entry["trace_id"], parentSC.TraceID())
		}
		if entry["span_id"] != handlerSC.SpanID().String() {
			t.Errorf("log line %d span_id = %v, want %s", i, entry["span_id"], handlerSC.SpanID())
		}
	}
}

type nilExtractPropagator struct{}

func (nilExtractPropagator) Inject(context.Context, propagation.TextMapCarrier) {}
func (nilExtractPropagator) Extract(context.Context, propagation.TextMapCarrier) context.Context {
	return nil
}
func (nilExtractPropagator) Fields() []string { return nil }

func TestPropagatorCompositeComparabilityBaggageAndNilExtract(t *testing.T) {
	tp, _ := newTestTracerProvider(t)
	composite := propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	)
	prop := otelobs.NewPropagator(composite)

	// Pointer-backed propagator must be comparable even when wrapping an uncomparable slice.
	if prop != prop { //nolint:gocritic // intentionally verifying interface comparability does not panic
		t.Fatalf("propagator not equal to itself")
	}

	member, err := baggage.NewMember("tenant", "acme")
	if err != nil {
		t.Fatalf("baggage.NewMember: %v", err)
	}
	bag, err := baggage.New(member)
	if err != nil {
		t.Fatalf("baggage.New: %v", err)
	}
	ctx := baggage.ContextWithBaggage(t.Context(), bag)
	ctx, span := tp.Tracer("test").Start(ctx, "root")
	defer span.End()

	carrier := observe.Carrier{}
	prop.Inject(ctx, carrier)

	extracted := prop.Extract(t.Context(), carrier)
	if got := baggage.FromContext(extracted).Member("tenant").Value(); got != "acme" {
		t.Fatalf("extracted baggage tenant = %q, want acme", got)
	}
	if got := trace.SpanContextFromContext(extracted).TraceID(); got != span.SpanContext().TraceID() {
		t.Fatalf("extracted traceID = %s, want %s", got, span.SpanContext().TraceID())
	}

	// Custom propagator returning nil must fall back to input ctx.
	nilProp := otelobs.NewPropagator(nilExtractPropagator{})
	base := t.Context()
	if got := nilProp.Extract(base, observe.Carrier{"k": "v"}); got != base {
		t.Fatalf("nil-returning Extract must return input ctx unchanged")
	}
}

func TestTraceAndMetricEdgeCasesAndConcurrency(t *testing.T) {
	tp, exp := newTestTracerProvider(t)
	mp, reader := newTestMeterProvider(t)

	// Partial WithSpanKind override returning SpanKindUnspecified falls back to defaultSpanKind.
	traceObs := otelobs.NewTraceObserver(tp, otelobs.WithSpanKind(func(op observe.Operation) trace.SpanKind {
		if op.Action == "execute" {
			return trace.SpanKindClient
		}
		return trace.SpanKindUnspecified
	}))
	_, endPub := traceObs.Start(t.Context(), observe.Operation{
		Component: observe.ComponentMessageInbox,
		Action:    observe.ActionHandle,
		Role:      observe.RoleConsumer,
		Handler:   "billing-consumer",
	})
	endPub(observe.Result{Outcome: observe.OutcomeDuplicate, Err: errors.New("dup err")})

	_, endExec := traceObs.Start(t.Context(), observe.Operation{
		Component: "idempotency",
		Action:    "execute",
	})
	endExec(observe.Result{Outcome: observe.OutcomeError})

	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	if spans[0].SpanKind != trace.SpanKindConsumer {
		t.Errorf("fallback SpanKind = %v, want Consumer", spans[0].SpanKind)
	}
	if got := attrMap(spans[0].Attributes)[observe.AttrConsumer].AsString(); got != "billing-consumer" {
		t.Errorf("message.inbox consumer attr = %q, want billing-consumer", got)
	}
	if spans[0].Status.Code != codes.Error {
		t.Errorf("OutcomeDuplicate with non-nil Err status = %v, want Error", spans[0].Status.Code)
	}
	if spans[1].SpanKind != trace.SpanKindClient || spans[1].Status.Code != codes.Error || spans[1].Status.Description != "error" {
		t.Errorf("span[1] = (%v, %+v), want (Client, Error/error)", spans[1].SpanKind, spans[1].Status)
	}

	// Custom duration buckets + negative duration clamp + concurrent Start/end under -race.
	wantBounds := []float64{0.01, 0.1, 1}
	metricObs, err := otelobs.NewMetricObserver(mp, otelobs.WithDurationBuckets(wantBounds...))
	if err != nil {
		t.Fatalf("NewMetricObserver: %v", err)
	}
	obs := observe.MultiObserver(traceObs, metricObs)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, end := obs.Start(t.Context(), observe.Operation{Component: "task", Action: "handle", Kind: "k"})
			var endWG sync.WaitGroup
			for range 4 {
				endWG.Go(func() {
					end(observe.Result{Outcome: observe.OutcomeSuccess, Duration: -time.Second})
				})
			}
			endWG.Wait()
		})
	}
	wg.Wait()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	for _, m := range rm.ScopeMetrics[0].Metrics {
		switch m.Name {
		case otelobs.DefaultMetricPrefix + ".total":
			if got := m.Data.(metricdata.Sum[int64]).DataPoints[0].Value; got != 8 {
				t.Errorf("concurrent counter = %d, want 8", got)
			}
		case otelobs.DefaultMetricPrefix + ".duration":
			dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
			if !slices.Equal(dp.Bounds, wantBounds) {
				t.Errorf("custom bounds = %v, want %v", dp.Bounds, wantBounds)
			}
			if dp.Count != 8 || dp.Sum < 0 {
				t.Errorf("histogram count=%d sum=%f, want count=8 sum>=0", dp.Count, dp.Sum)
			}
		}
	}

	// Unsampled valid SpanContext still injects trace_id/span_id into logs.
	unsampledTP := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
	t.Cleanup(func() { _ = unsampledTP.Shutdown(context.Background()) })
	uCtx, uSpan := unsampledTP.Tracer("unsampled").Start(t.Context(), "op")
	var uBuf bytes.Buffer
	uLogger := slog.New(logging.NewHandler(slog.NewJSONHandler(&uBuf, nil), logging.WithHandleFunc(otelobs.LogAttrs)))
	uLogger.InfoContext(uCtx, "unsampled")
	uSpan.End()
	var uEntry map[string]any
	if err := json.Unmarshal(uBuf.Bytes(), &uEntry); err != nil {
		t.Fatalf("unmarshal unsampled log: %v", err)
	}
	if uEntry["trace_id"] != uSpan.SpanContext().TraceID().String() {
		t.Errorf("unsampled log trace_id = %v, want %s", uEntry["trace_id"], uSpan.SpanContext().TraceID())
	}
}
