# OpenTelemetry Observe Adapter

OpenTelemetry adapter for `github.com/go-jimu/components/observe` and
`github.com/go-jimu/components/logging`.

Non-test code imports only the OpenTelemetry Go API packages (`otel`, `trace`,
`metric`, `propagation`, `attribute`, `codes`). SDK lifecycle, resource
configuration, and OTLP exporters remain in your service's runtime composition.

## Install

```sh
go get github.com/go-jimu/contrib/observe/otel@latest
```

## Usage

```go
package main

import (
	"github.com/go-jimu/components/logging"
	"github.com/go-jimu/components/observe"
	otelobs "github.com/go-jimu/contrib/observe/otel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func setupObserve(tp trace.TracerProvider, mp metric.MeterProvider) (observe.Propagator, observe.Observer, error) {
	// Correlate slog records with active OpenTelemetry spans.
	logging.Apply(logging.WithHandleFunc(otelobs.LogAttrs))

	// Bridge W3C trace propagation across outbox, Kafka, and task headers.
	prop := otelobs.NewPropagator(otel.GetTextMapPropagator())

	// Combine tracing and bounded-cardinality metrics into one observe.Observer.
	traceObs := otelobs.NewTraceObserver(tp)
	metricObs, err := otelobs.NewMetricObserver(mp)
	if err != nil {
		return nil, nil, err
	}
	return prop, observe.MultiObserver(traceObs, metricObs), nil
}
```

## Verification

```sh
go test -race ./...
```
