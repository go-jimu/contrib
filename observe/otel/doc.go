// Package otel bridges github.com/go-jimu/components/observe and
// github.com/go-jimu/components/logging to the OpenTelemetry Go API. It
// imports the API only: the application sets up the SDK, resources, and
// exporters.
//
// # Runtime composition
//
// Build the propagator and observers once at startup:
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
// # Tracing
//
// NewTraceObserver starts one span per observe.Operation, named
// "<component>.<action>" by default. Its span kind follows Operation.Role:
// SpanKindProducer for RoleProducer, SpanKindConsumer for RoleConsumer, and
// SpanKindInternal otherwise. Span attributes carry the Operation's non-empty
// fields under the names of "Attributes" in package observe, which the
// components' logs use too.
//
// On completion, a nil Err with OutcomeSuccess, OutcomeDuplicate, or no
// outcome leaves the span status Unset; otherwise the span records Err when
// non-nil and sets codes.Error.
//
// # Metrics
//
// NewMetricObserver records two instruments per observe.Operation under the
// prefix "jimu.operation" by default:
//
//   - <prefix>.total (Int64Counter, unit "{operation}")
//   - <prefix>.duration (Float64Histogram, unit "s")
//
// Their attributes are the bounded-cardinality dimensions only: component,
// operation, outcome, final, and the non-empty Kind, Handler, Queue, and
// Scope, named as on spans. Operation.ID, Key, and Attempt stay on spans.
// Role is omitted: component and operation determine it.
package otel
