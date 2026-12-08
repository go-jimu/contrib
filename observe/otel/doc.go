// Package otel bridges github.com/go-jimu/components/observe and
// github.com/go-jimu/components/logging to the OpenTelemetry Go API
// (go.opentelemetry.io/otel).
//
// Non-test code depends only on OpenTelemetry API packages (otel, trace,
// metric, propagation, attribute, codes); SDK setup, resource detection, and
// OTLP exporters stay in application runtime composition.
//
// # Runtime composition
//
// Build the propagator and observers once at startup and wire them into
// go-jimu components and adapters:
//
//	prop := otelobs.NewPropagator(otel.GetTextMapPropagator())
//	traceObs := otelobs.NewTraceObserver(tracerProvider)
//	metricObs, err := otelobs.NewMetricObserver(meterProvider)
//	obs := observe.MultiObserver(traceObs, metricObs)
//
//	logging.Apply(logging.WithHandleFunc(otelobs.LogAttrs))
//
// Pass prop and obs to event/inmem, event/outbox, message, message/kafka,
// message/inbox, idempotency, and task.
//
// # Propagation
//
// observe.Carrier structurally satisfies propagation.TextMapCarrier, so
// NewPropagator delegates directly to an OpenTelemetry TextMapPropagator
// without copying.
//
// # Tracing
//
// NewTraceObserver starts one span per observe.Operation, named
// "<component>.<action>" by default (override with WithSpanName), with
// SpanKindProducer for publish/dispatch/enqueue, SpanKindConsumer for
// consume/handle, and SpanKindInternal otherwise (override with WithSpanKind).
// Attributes use the canonical snake_case keys from components/observe.
//
// On completion, OutcomeSuccess and OutcomeDuplicate (with nil Err) leave the
// span status Unset; all failure outcomes record Err (when non-nil) and set
// codes.Error.
//
// # Metrics
//
// NewMetricObserver records two instruments per observe.Operation under the
// prefix "jimu.operation" (override with WithMetricPrefix):
//
//   - <prefix>.total (Int64Counter, unit "{operation}")
//   - <prefix>.duration (Float64Histogram, unit "s")
//
// Metric attributes include only bounded-cardinality dimensions (component,
// operation, outcome, final, and non-empty kind/handler/queue/scope). High-
// cardinality identifiers (Operation.ID, Operation.Key, and Operation.Attempt)
// are recorded on spans only and are excluded from metrics.
//
// # Logging
//
// LogAttrs implements logging.HandleFunc and adds trace_id and span_id from
// ctx's active OpenTelemetry span to every slog.Record. ContinueTrace copies
// only the SpanContext from one context onto another without inheriting
// cancellation or other values.
package otel
