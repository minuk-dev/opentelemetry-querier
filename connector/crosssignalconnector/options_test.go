package crosssignalconnector_test

import (
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/connector/crosssignalconnector"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/require"
)

func TestJoinPreservesLogOptions(t *testing.T) {
	t.Parallel()

	metrics := &fakeHandler{result: metricResult(1), err: nil, seen: nil}
	logs := &fakeHandler{result: logResult("api"), err: nil, seen: nil}
	sut := crosssignalconnector.New(map[qdata.Signal]pipeline.Handler{
		qdata.SignalMetrics: metrics, qdata.SignalLogs: logs,
	})

	left, right := qdata.SelectNode(qdata.SignalLogs, nil), qdata.SelectNode(qdata.SignalMetrics, nil)
	for range 2 {
		query := &qdata.Query{
			Plan:       qdata.Plan(qdata.BinaryNode(qdata.BinAnd, left, right, &qdata.VectorMatch{On: []string{"job"}})),
			LogOptions: &qdata.LogOptions{Limit: 1, Direction: "forward"},
		}
		_, err := sut.Dispatch(t.Context(), query)
		require.NoError(t, err)
		require.Nil(t, metrics.seen.GetLogOptions())
		options := logs.seen.GetLogOptions()
		require.EqualValues(t, 1, options.GetLimit())
		require.Equal(t, "forward", options.GetDirection())
		options.Direction = "backward"

		require.Equal(t, "forward", query.GetLogOptions().GetDirection())

		left, right = right, left
	}
}
