// Package connector defines the Connector component category and its Factory,
// mirroring go.opentelemetry.io/collector/connector. A Connector is a pipeline
// terminal (it satisfies dispatcher.Dispatcher) that, instead of hitting storage,
// bridges pipelines: it fans a query out to per-signal target pipelines and
// combines their results. This is how a cross-signal query is executed without a
// unified backend — each single-signal subtree runs through its own pipeline
// (processors and all), and the connector joins the results.
package connector

import (
	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

// Connector is a pipeline terminal that bridges to other pipelines. It is a
// dispatcher.Dispatcher so it can occupy a pipeline's terminal slot.
type Connector interface {
	dispatcher.Dispatcher
}

// InputValidator lets an assembled connector check its input against resolved targets.
type InputValidator interface {
	ValidateInput(signal qdata.Signal) error
}
