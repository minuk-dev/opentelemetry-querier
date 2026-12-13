// Package extension defines independently configurable service components.
package extension

import "github.com/minuk-dev/opentelemetry-querier/component"

// Extension is an optional service component with its own lifecycle.
type Extension interface {
	component.Component
}
