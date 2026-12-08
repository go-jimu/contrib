package otel

import (
	"context"
	"sync"

	"github.com/go-jimu/components/observe"
	gootel "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// DefaultInstrumentationName is the default OpenTelemetry instrumentation
// scope name used by NewTraceObserver and NewMetricObserver.
const DefaultInstrumentationName = "github.com/go-jimu/contrib/observe/otel"

// TraceOption configures NewTraceObserver.
type TraceOption func(*traceConfig)

type traceConfig struct {
	name       string
	tracerOpts []trace.TracerOption
	spanName   func(observe.Operation) string
	spanKind   func(observe.Operation) trace.SpanKind
}

func defaultTraceConfig() traceConfig {
	return traceConfig{
		name:     DefaultInstrumentationName,
		spanName: defaultSpanName,
		spanKind: defaultSpanKind,
	}
}

// WithTracerName sets the instrumentation scope name passed to
// TracerProvider.Tracer. Empty values are ignored.
func WithTracerName(name string) TraceOption {
	return func(c *traceConfig) {
		if name != "" {
			c.name = name
		}
	}
}

// WithTracerOptions appends options passed to TracerProvider.Tracer, such as
// trace.WithInstrumentationVersion.
func WithTracerOptions(opts ...trace.TracerOption) TraceOption {
	return func(c *traceConfig) {
		c.tracerOpts = append(c.tracerOpts, opts...)
	}
}

// WithSpanName overrides how a span name is formatted from an Operation. Nil
// functions are ignored.
func WithSpanName(fn func(observe.Operation) string) TraceOption {
	return func(c *traceConfig) {
		if fn != nil {
			c.spanName = fn
		}
	}
}

// WithSpanKind overrides how trace.SpanKind is chosen for an Operation, by
// default from Operation.Role. A function returning SpanKindUnspecified
// falls back to the default; nil functions are ignored.
func WithSpanKind(fn func(observe.Operation) trace.SpanKind) TraceOption {
	return func(c *traceConfig) {
		if fn != nil {
			c.spanKind = fn
		}
	}
}

// NewTraceObserver returns an observe.Observer that creates an OpenTelemetry
// span for each Operation. When tp is nil, otel.GetTracerProvider() is used.
func NewTraceObserver(tp trace.TracerProvider, opts ...TraceOption) observe.Observer {
	cfg := defaultTraceConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if tp == nil {
		tp = gootel.GetTracerProvider()
	}
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	return &traceObserver{
		tracer: tp.Tracer(cfg.name, cfg.tracerOpts...),
		cfg:    cfg,
	}
}

type traceObserver struct {
	tracer trace.Tracer
	cfg    traceConfig
}

func (o *traceObserver) Start(ctx context.Context, op observe.Operation) (context.Context, func(observe.Result)) {
	if ctx == nil {
		ctx = context.Background()
	}
	name := o.cfg.spanName(op)
	if name == "" {
		name = defaultSpanName(op)
	}
	kind := o.cfg.spanKind(op)
	if kind == trace.SpanKindUnspecified {
		kind = defaultSpanKind(op)
	}
	ctx, span := o.tracer.Start(
		ctx,
		name,
		trace.WithSpanKind(kind),
		trace.WithAttributes(spanAttributes(op)...),
	)
	var once sync.Once
	return ctx, func(res observe.Result) {
		once.Do(func() {
			defer span.End()
			var endAttrs [2]attribute.KeyValue
			n := 0
			if res.Outcome != "" {
				endAttrs[n] = attribute.String(observe.AttrOutcome, string(res.Outcome))
				n++
			}
			if res.Final {
				endAttrs[n] = attribute.Bool(observe.AttrFinal, true)
				n++
			}
			if n > 0 {
				span.SetAttributes(endAttrs[:n]...)
			}
			if res.Err != nil {
				span.RecordError(res.Err)
			}
			if isFailureOutcome(res) {
				desc := string(res.Outcome)
				if res.Err != nil {
					desc = res.Err.Error()
				}
				span.SetStatus(codes.Error, desc)
			}
		})
	}
}

func defaultSpanName(op observe.Operation) string {
	switch {
	case op.Component != "" && op.Action != "":
		return op.Component + "." + op.Action
	case op.Component != "":
		return op.Component
	case op.Action != "":
		return op.Action
	default:
		return "operation"
	}
}

// defaultSpanKind maps the Role the component set: the component knows
// whether its work crosses a process boundary, so the Action is not guessed.
func defaultSpanKind(op observe.Operation) trace.SpanKind {
	switch op.Role {
	case observe.RoleProducer:
		return trace.SpanKindProducer
	case observe.RoleConsumer:
		return trace.SpanKindConsumer
	default:
		return trace.SpanKindInternal
	}
}

func isFailureOutcome(res observe.Result) bool {
	if res.Err != nil {
		return true
	}
	switch res.Outcome {
	case "", observe.OutcomeSuccess, observe.OutcomeDuplicate:
		return false
	default:
		return true
	}
}

func spanAttributes(op observe.Operation) []attribute.KeyValue {
	keys := op.AttrKeys()
	attrs := make([]attribute.KeyValue, 0, 9)
	if op.Component != "" {
		attrs = append(attrs, attribute.String(observe.AttrComponent, op.Component))
	}
	if op.Action != "" {
		attrs = append(attrs, attribute.String(observe.AttrOperation, op.Action))
	}
	if op.Kind != "" {
		attrs = append(attrs, attribute.String(keys.Kind, op.Kind))
	}
	if op.Key != "" {
		attrs = append(attrs, attribute.String(keys.Key, op.Key))
	}
	if op.ID != "" {
		attrs = append(attrs, attribute.String(keys.ID, op.ID))
	}
	if op.Handler != "" {
		attrs = append(attrs, attribute.String(keys.Handler, op.Handler))
	}
	if op.Queue != "" {
		attrs = append(attrs, attribute.String(observe.AttrQueue, op.Queue))
	}
	if op.Scope != "" {
		attrs = append(attrs, attribute.String(observe.AttrScope, op.Scope))
	}
	if op.Attempt > 0 {
		attrs = append(attrs, attribute.Int(observe.AttrAttempt, op.Attempt))
	}
	return attrs
}
