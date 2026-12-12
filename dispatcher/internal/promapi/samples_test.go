package promapi_test

import (
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher/internal/promapi"
)

func TestInvalidMetricTimestamp(t *testing.T) {
	t.Parallel()

	for _, seconds := range []float64{-62135596801, 253402300800, 1e30} {
		points, err := promapi.DecodeMetricPoints("vector", []any{seconds, "1"}, nil)
		if err == nil || points != nil {
			t.Fatalf("accepted timestamp %v", seconds)
		}
	}
}
