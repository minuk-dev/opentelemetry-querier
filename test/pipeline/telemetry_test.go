package pipeline_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestCacheAndBackendTelemetry(t *testing.T) {
	t.Parallel()

	spans := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	telemetry, err := pipeline.NewTelemetry(meters, tracer)
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		require.NoError(t, meters.Shutdown(ctx))
		require.NoError(t, tracer.Shutdown(ctx))
	})

	var calls atomic.Int32

	backend := cacheDispatcher{Base: dispatcher.Base{},
		handle: func(context.Context, *qdata.Query) (*qdata.Result, error) {
			if calls.Add(1) == 1 {
				return nil, qerror.New(qerror.CodeUnavailable, "private upstream message")
			}

			return new(qdata.Result), nil
		}}
	pipe := pipeline.New("test", []processor.Processor{newCache(t, 4096, "")}, backend)
	pipe.Telemetry = telemetry

	const traceID = "1234567890abcdef1234567890abcdef"

	queryWithTrace := func() *qdata.Query {
		query := cacheQuery()
		query.Header = map[string]*qdata.HeaderValues{
			"Traceparent": {Values: []string{"00-" + traceID + "-0123456789abcdef-01"}},
		}

		return query
	}

	_, err = pipe.Handle(t.Context(), queryWithTrace())
	require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))

	for range 2 { // retry miss, then cache hit
		_, err = pipe.Handle(t.Context(), queryWithTrace())
		require.NoError(t, err)
	}

	require.EqualValues(t, 2, calls.Load())

	checkBackendSpans(t, spans, traceID)

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))
	require.Equal(t, map[string]int64{"hit": 1, "miss": 2}, metricCounts(data, "querier.query.cache.lookups"))
	require.Equal(t, map[string]int64{"success": 2, "backend_unavailable": 1},
		metricCounts(data, "querier.query.requests"))
}

func checkBackendSpans(t *testing.T, spans *tracetest.SpanRecorder, traceID string) {
	t.Helper()

	var outcomes []string

	for _, span := range spans.Ended() {
		require.Equal(t, traceID, span.SpanContext().TraceID().String())
		require.Empty(t, span.Events())

		for _, attr := range span.Attributes() {
			require.NotContains(t, attr.Value.String(), "private upstream message")

			if span.Name() == "query.backend" && attr.Key == "outcome" {
				outcomes = append(outcomes, attr.Value.AsString())
			}
		}
	}

	require.Equal(t, []string{"backend_unavailable", "success"}, outcomes)
}

func metricCounts(data metricdata.ResourceMetrics, name string) map[string]int64 {
	counts := map[string]int64{}

	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != name {
				continue
			}

			sum, _ := instrument.Data.(metricdata.Sum[int64])
			for _, point := range sum.DataPoints {
				outcome, _ := point.Attributes.Value("outcome")
				counts[outcome.AsString()] += point.Value
			}
		}
	}

	return counts
}
