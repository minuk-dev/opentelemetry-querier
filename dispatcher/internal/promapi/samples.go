// Package promapi decodes metric samples shared by Prometheus and Loki.
package promapi

import (
	"errors"
	"strconv"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

var errInvalidSample = errors.New("malformed upstream metric sample")

// DecodeMetricPoints decodes a Prometheus-compatible vector or matrix series.
// Never present the valid prefix of a corrupt series as a complete result.
func DecodeMetricPoints(kind string, value []any, values [][]any) ([]*qdata.MetricPoint, error) {
	switch kind {
	case "vector":
		if value == nil || values != nil {
			return nil, errInvalidSample
		}

		values = [][]any{value}
	case "matrix":
		if value != nil || values == nil {
			return nil, errInvalidSample
		}
	default:
		return nil, errInvalidSample
	}

	points := make([]*qdata.MetricPoint, 0, len(values))
	for _, pair := range values {
		point, err := decodePoint(pair)
		if err != nil {
			return nil, err
		}

		points = append(points, point)
	}

	return points, nil
}

func decodePoint(pair []any) (*qdata.MetricPoint, error) {
	const fields = 2
	if len(pair) != fields {
		return nil, errInvalidSample
	}

	seconds, ok := pair[0].(float64)
	if !ok {
		return nil, errInvalidSample
	}

	raw, ok := pair[1].(string)
	if !ok {
		return nil, errInvalidSample
	}

	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return nil, errInvalidSample
	}

	stamp := qdata.TimestampFromSeconds(seconds)
	if stamp == nil {
		return nil, errInvalidSample
	}

	return &qdata.MetricPoint{Start: stamp, End: stamp, Value: qdata.Double(parsed)}, nil
}
