package otel

import (
	"context"
	"log/slog"

	"github.com/go-jimu/components/logging"
	"go.opentelemetry.io/otel/trace"
)

var _ logging.HandleFunc = LogAttrs

// LogAttrs is a logging.HandleFunc that adds trace_id and span_id of ctx's
// active span to record.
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

// ContinueTrace returns ctx carrying the valid SpanContext of from, without
// from's cancellation or other values, or ctx unchanged when from carries
// none.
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
