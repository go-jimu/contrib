package otel

import (
	"context"
	"log/slog"

	"github.com/go-jimu/components/logging"
	"go.opentelemetry.io/otel/trace"
)

// Compile-time check: LogAttrs satisfies logging.HandleFunc directly.
var _ logging.HandleFunc = LogAttrs

// LogAttrs is a logging.HandleFunc that adds trace_id and span_id from the
// active OpenTelemetry span in ctx to record. Pass it to
// logging.Apply(logging.WithHandleFunc(otel.LogAttrs)).
func LogAttrs(ctx context.Context, record *slog.Record) {
	if ctx == nil || record == nil {
		return
	}
	span := trace.SpanContextFromContext(ctx)
	if !span.IsValid() {
		return
	}
	record.AddAttrs(
		slog.String("trace_id", span.TraceID().String()),
		slog.String("span_id", span.SpanID().String()),
	)
}

// ContinueTrace returns ctx carrying the valid trace.SpanContext of from, or
// ctx unchanged when from carries none. It copies only the span context: no
// other values and no cancellation from from.
func ContinueTrace(ctx, from context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if from == nil {
		return ctx
	}
	span := trace.SpanContextFromContext(from)
	if !span.IsValid() {
		return ctx
	}
	return trace.ContextWithSpanContext(ctx, span)
}
