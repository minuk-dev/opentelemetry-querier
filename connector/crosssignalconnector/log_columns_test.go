package crosssignalconnector_test

import (
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/connector/crosssignalconnector"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/require"
)

func TestJoinPreservesLogBodyAttribute(t *testing.T) {
	t.Parallel()

	logs := logResult("api")
	original := logs.GetLogs().GetRecords()[0].GetAttributes()
	qdata.AttrPutString(original, "body", "label")

	other := logResult("other").GetLogs().GetRecords()[0]
	qdata.AttrPutString(other.GetAttributes(), "label_body", "taken")
	logs.GetLogs().Records = append(logs.GetLogs().GetRecords(), other)
	sut := crosssignalconnector.New(map[qdata.Signal]pipeline.Handler{
		qdata.SignalMetrics: &fakeHandler{result: metricResult(1), err: nil, seen: nil},
		qdata.SignalLogs:    &fakeHandler{result: logs, err: nil, seen: nil},
	})
	result, err := sut.Dispatch(t.Context(), &qdata.Query{Plan: joinPlan("job")})
	require.NoError(t, err)
	require.NoError(t, qdata.ValidateTable(result.GetTable()))
	require.Equal(t, "boom", rowValue(t, result, "body"))
	require.Equal(t, "label", rowValue(t, result, "label_label_body"))

	value, ok := qdata.AttrGet(original, "body")
	require.True(t, ok)
	require.Equal(t, "label", qdata.ValueString(value))
}
