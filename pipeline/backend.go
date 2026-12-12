package pipeline

import "github.com/minuk-dev/opentelemetry-querier/dispatcher"

// Admission, retry and circuit wrappers do not change the backend's query capabilities.
func backend(current dispatcher.Dispatcher) dispatcher.Dispatcher {
	for {
		switch wrapped := current.(type) {
		case retryDispatcher:
			current = wrapped.Dispatcher
		case circuitDispatcher:
			current = wrapped.Dispatcher
		case limitedBackend:
			current = wrapped.Dispatcher
		default:
			return current
		}
	}
}
