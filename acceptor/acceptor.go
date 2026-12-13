// Package acceptor defines the Acceptor component category and its Factory,
// mirroring go.opentelemetry.io/collector/receiver. An Acceptor accepts queries
// from clients over some transport and feeds them to the pipeline (its "next
// consumer"), then serializes the result back. The default acceptor speaks OTQP;
// alternatives can speak backend-native query APIs.
package acceptor

import "github.com/minuk-dev/opentelemetry-querier/component"

// Acceptor is a component that accepts client queries. It is a component.Component
// (Start binds listeners, Shutdown stops them).
type Acceptor interface {
	component.Component
}
