// Package dispatcher defines the Dispatcher component category and its Factory,
// mirroring go.opentelemetry.io/collector/exporter. A Dispatcher is the terminal
// pipeline stage that renders a qdata Query to a concrete storage backend,
// executes it, and parses the backend response back into a qdata Result.
package dispatcher

import (
	"context"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

// Dispatcher sends a query to storage and returns the result. It is also a
// component.Component for lifecycle (opening/closing backend clients).
type Dispatcher interface {
	component.Component

	// Dispatch renders q to the backend, executes it, and returns the result.
	// The returned Result's Signal should match q.Signal.
	Dispatch(ctx context.Context, q *qdata.Query) (*qdata.Result, error)
}

// TimeCapabilityProvider opts into translating query time adjustments.
// Unspecified adjustments remain disabled during pipeline admission.
type TimeCapabilityProvider interface {
	TimeCapabilities() qdata.TimeCapabilities
}

// Base provides no-op lifecycle methods for dispatchers that need no setup.
type Base struct{}

// Start is a no-op.
func (Base) Start(context.Context, component.Host) error { return nil }

// Shutdown is a no-op.
func (Base) Shutdown(context.Context) error { return nil }
