package otel

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-jimu/components/observe"
	gootel "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
)

// DefaultMetricPrefix is the default prefix for instruments created by
// NewMetricObserver ("jimu.operation.total" and "jimu.operation.duration").
const DefaultMetricPrefix = "jimu.operation"

// defaultDurationBuckets provides second-scale histogram boundaries aligned
// with OTel semantic conventions for duration metrics in seconds.
var defaultDurationBuckets = []float64{
	0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10,
}

// MetricOption configures NewMetricObserver.
type MetricOption func(*metricConfig)

type metricConfig struct {
	name            string
	meterOpts       []metric.MeterOption
	prefix          string
	durationBuckets []float64
}

func defaultMetricConfig() metricConfig {
	return metricConfig{
		name:            DefaultInstrumentationName,
		prefix:          DefaultMetricPrefix,
		durationBuckets: defaultDurationBuckets,
	}
}

// WithMeterName sets the instrumentation scope name passed to
// MeterProvider.Meter. Empty values are ignored.
func WithMeterName(name string) MetricOption {
	return func(c *metricConfig) {
		if name != "" {
			c.name = name
		}
	}
}

// WithMeterOptions appends options passed to MeterProvider.Meter, such as
// metric.WithInstrumentationVersion.
func WithMeterOptions(opts ...metric.MeterOption) MetricOption {
	return func(c *metricConfig) {
		c.meterOpts = append(c.meterOpts, opts...)
	}
}

// WithMetricPrefix sets the metric name prefix (DefaultMetricPrefix by
// default), producing "<prefix>.total" and "<prefix>.duration". Empty values
// are ignored.
func WithMetricPrefix(prefix string) MetricOption {
	return func(c *metricConfig) {
		if prefix != "" {
			c.prefix = prefix
		}
	}
}

// WithDurationBuckets overrides the advisory explicit bucket boundaries (in
// seconds) for "<prefix>.duration". Empty slices are ignored.
func WithDurationBuckets(bounds ...float64) MetricOption {
	return func(c *metricConfig) {
		if len(bounds) > 0 {
			c.durationBuckets = append([]float64(nil), bounds...)
		}
	}
}

// NewMetricObserver returns an observe.Observer that records operation counts
// and durations through an OpenTelemetry MeterProvider. When mp is nil,
// otel.GetMeterProvider() is used.
//
// Only bounded-cardinality operation dimensions are attached as metric
// attributes; Operation.ID, Operation.Key, and Operation.Attempt are omitted.
func NewMetricObserver(mp metric.MeterProvider, opts ...MetricOption) (observe.Observer, error) {
	cfg := defaultMetricConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if mp == nil {
		mp = gootel.GetMeterProvider()
	}
	if mp == nil {
		mp = metricnoop.NewMeterProvider()
	}
	meter := mp.Meter(cfg.name, cfg.meterOpts...)
	total, err := meter.Int64Counter(
		cfg.prefix+".total",
		metric.WithUnit("{operation}"),
		metric.WithDescription("Total number of go-jimu component operations."),
	)
	if err != nil {
		return nil, fmt.Errorf("observe otel: create counter %s.total: %w", cfg.prefix, err)
	}
	duration, err := meter.Float64Histogram(
		cfg.prefix+".duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of go-jimu component operations in seconds."),
		metric.WithExplicitBucketBoundaries(cfg.durationBuckets...),
	)
	if err != nil {
		return nil, fmt.Errorf("observe otel: create histogram %s.duration: %w", cfg.prefix, err)
	}
	return &metricObserver{
		total:    total,
		duration: duration,
	}, nil
}

type metricObserver struct {
	total    metric.Int64Counter
	duration metric.Float64Histogram
}

func (o *metricObserver) Start(ctx context.Context, op observe.Operation) (context.Context, func(observe.Result)) {
	if ctx == nil {
		ctx = context.Background()
	}
	startedAt := time.Now()
	var once sync.Once
	return ctx, func(res observe.Result) {
		once.Do(func() {
			elapsed := res.Duration
			if elapsed <= 0 {
				elapsed = time.Since(startedAt)
			}
			if elapsed < 0 {
				elapsed = 0
			}
			attrOpt := metric.WithAttributeSet(attribute.NewSet(metricAttributes(op, res)...))
			o.total.Add(ctx, 1, attrOpt)
			o.duration.Record(ctx, elapsed.Seconds(), attrOpt)
		})
	}
}

func metricAttributes(op observe.Operation, res observe.Result) []attribute.KeyValue {
	keys := keysForComponent(op.Component)
	attrs := make([]attribute.KeyValue, 0, 8)
	if op.Component != "" {
		attrs = append(attrs, attribute.String(observe.AttrComponent, op.Component))
	}
	if op.Action != "" {
		attrs = append(attrs, attribute.String(observe.AttrOperation, op.Action))
	}
	if res.Outcome != "" {
		attrs = append(attrs, attribute.String(observe.AttrOutcome, string(res.Outcome)))
	}
	attrs = append(attrs, attribute.Bool(observe.AttrFinal, res.Final))
	if op.Kind != "" {
		attrs = append(attrs, attribute.String(keys.kind, op.Kind))
	}
	if op.Handler != "" {
		attrs = append(attrs, attribute.String(keys.handler, op.Handler))
	}
	if op.Queue != "" {
		attrs = append(attrs, attribute.String(observe.AttrQueue, op.Queue))
	}
	if op.Scope != "" {
		attrs = append(attrs, attribute.String(observe.AttrScope, op.Scope))
	}
	return attrs
}
