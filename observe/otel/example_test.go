package otel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/go-jimu/components/logging"
	"github.com/go-jimu/components/observe"
	otelobs "github.com/go-jimu/contrib/observe/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func ExampleNewPropagator() {
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()

	prop := otelobs.NewPropagator(propagation.TraceContext{})
	ctx, span := tp.Tracer("example").Start(context.Background(), "publish")
	defer span.End()

	carrier := observe.Carrier{}
	observe.Inject(ctx, prop, carrier)

	extracted := observe.Extract(context.Background(), prop, carrier)
	fmt.Println(trace.SpanContextFromContext(extracted).TraceID() == span.SpanContext().TraceID())

	// Output:
	// true
}

func ExampleNewTraceObserver() {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	obs := otelobs.NewTraceObserver(tp)
	_, end := obs.Start(context.Background(), observe.Operation{
		Component: "message.kafka",
		Action:    "publish",
		Kind:      "order.created",
	})
	end(observe.Result{Outcome: observe.OutcomeSuccess})

	for _, sp := range exp.GetSpans() {
		fmt.Println(sp.Name, sp.SpanKind)
	}

	// Output:
	// message.kafka.publish producer
}

func ExampleLogAttrs() {
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()

	var buf bytes.Buffer
	logger := slog.New(logging.NewHandler(
		slog.NewJSONHandler(&buf, nil),
		logging.WithHandleFunc(otelobs.LogAttrs),
	))

	ctx, span := tp.Tracer("example").Start(context.Background(), "handle")
	logger.InfoContext(ctx, "processed")
	span.End()

	var entry map[string]any
	_ = json.Unmarshal(buf.Bytes(), &entry)
	fmt.Println(entry["trace_id"] == span.SpanContext().TraceID().String())
	fmt.Println(entry["span_id"] == span.SpanContext().SpanID().String())

	// Output:
	// true
	// true
}
