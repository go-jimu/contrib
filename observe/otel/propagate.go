package otel

import (
	"context"

	"github.com/go-jimu/components/observe"
	gootel "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Compile-time check: observe.Carrier satisfies OTel's TextMapCarrier directly.
var _ propagation.TextMapCarrier = observe.Carrier(nil)

// NewPropagator bridges an OpenTelemetry propagation.TextMapPropagator to
// observe.Propagator. When p is nil, each Inject and Extract delegates to
// otel.GetTextMapPropagator().
func NewPropagator(p propagation.TextMapPropagator) observe.Propagator {
	return &textMapPropagator{propagator: p}
}

type textMapPropagator struct {
	propagator propagation.TextMapPropagator
}

func (p *textMapPropagator) resolve() propagation.TextMapPropagator {
	if p.propagator != nil {
		return p.propagator
	}
	return gootel.GetTextMapPropagator()
}

func (p *textMapPropagator) Inject(ctx context.Context, carrier observe.Carrier) {
	if ctx == nil || carrier == nil {
		return
	}
	prop := p.resolve()
	if prop == nil {
		return
	}
	prop.Inject(ctx, carrier)
}

func (p *textMapPropagator) Extract(ctx context.Context, carrier observe.Carrier) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(carrier) == 0 {
		return ctx
	}
	prop := p.resolve()
	if prop == nil {
		return ctx
	}
	if derived := prop.Extract(ctx, carrier); derived != nil {
		return derived
	}
	return ctx
}
