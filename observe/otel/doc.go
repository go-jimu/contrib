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
// "<component>.<action>" by default (override with WithSpanName). Its span
// kind follows Operation.Role, which the component sets: SpanKindProducer
// for RoleProducer, SpanKindConsumer for RoleConsumer, and SpanKindInternal
// otherwise (override with WithSpanKind). Attribute names come from
// components/observe: Operation.AttrKeys names Kind, Key, ID, and Handler
// for the operation's component, such as message_kind for "message" and
// event_kind for "event.outbox", and the Attr* constants name the rest, so
// span attributes match the fields of the components' logs.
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
// Metric attributes include only the bounded-cardinality dimensions that
// observe.Operation names: component, operation, outcome, final, and the
// non-empty Kind, Handler, Queue, and Scope, under the same names as on
// spans. Operation.ID, Key, and Attempt identify one piece of work, so they
// are recorded on spans only. Role is not a metric attribute: component and
// operation determine it.
//
// # Logging
//
// LogAttrs implements logging.HandleFunc and adds trace_id and span_id from
// ctx's active OpenTelemetry span to every slog.Record. ContinueTrace copies
// only the SpanContext from one context onto another without inheriting
// cancellation or other values.
package otel
