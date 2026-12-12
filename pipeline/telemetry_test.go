package pipeline_test

import (
	"context"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/processor"
	"go.opentelemetry.io/otel/attribute"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestExportedQueryTelemetry(t *testing.T) {
	t.Parallel()

	recorder := tracetest.NewSpanRecorder()
	traceProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	telemetry, err := pipeline.NewTelemetry(meters, traceProvider)
	require.NoError(t, err)

	backend := &stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}}
	pipe := pipeline.New("test", nil, backend)
	pipe.Telemetry = telemetry
	_, err = pipe.Handle(t.Context(), &qdata.Query{})
	require.NoError(t, err)

	denied := pipe.ObserveIngress(func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
		_, finish := pipe.StartAuthentication(ctx)
		err := qerror.New(qerror.CodePermissionDenied, "secret")
		finish(err)

		return nil, err
	})
	_, err = denied(t.Context(), &qdata.Query{})
	require.Error(t, err)

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	found := false

	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "querier.query.requests" {
				continue
			}

			found = true
			counts, ok := instrument.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			require.Len(t, counts.DataPoints, 2)
		}
	}

	require.True(t, found)

	dispatched := 0

	for _, span := range recorder.Ended() {
		if span.Name() == "query.backend" {
			dispatched++
		}

		for _, attr := range span.Attributes() {
			require.NotContains(t, attr.Value.String(), "secret")
		}
	}

	require.Equal(t, 1, dispatched)
}

func TestCacheAndBackendTelemetry(t *testing.T) {
	t.Parallel()

	spans := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	telemetry, err := pipeline.NewTelemetry(meters, tracer)
	require.NoError(t, err)

	backend := deadlineDispatcher{Base: dispatcher.Base{}, run: func(ctx context.Context) (*qdata.Result, error) {
		processor.ObserveCache(ctx, false)

		return nil, qerror.New(qerror.CodeUnavailable, "private upstream message")
	}}
	pipe := pipeline.New("test", nil, backend)
	pipe.Telemetry = telemetry

	const traceID = "1234567890abcdef1234567890abcdef"

	query := &qdata.Query{Header: map[string]*qdata.HeaderValues{
		"Traceparent": {Values: []string{"00-" + traceID + "-0123456789abcdef-01"}},
	}}
	_, err = pipe.Handle(t.Context(), query)
	require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))

	hit := pipe.ObserveIngress(func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
		processor.ObserveCache(ctx, true)

		return new(qdata.Result), nil
	})
	_, err = hit(t.Context(), query)
	require.NoError(t, err)

	found := false

	for _, span := range spans.Ended() {
		require.Equal(t, traceID, span.SpanContext().TraceID().String())

		if span.Name() == "query.backend" {
			found = true

			require.Contains(t, span.Attributes(), attribute.String("outcome", "backend_unavailable"))
			require.Empty(t, span.Events())
		}
	}

	require.True(t, found)

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))
	require.Equal(t, map[string]int64{"hit": 1, "miss": 1}, metricCounts(data, "querier.query.cache.lookups"))
	require.Equal(t, map[string]int64{"success": 1, "backend_unavailable": 1},
		metricCounts(data, "querier.query.requests"))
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
