package crosssignalconnector_test

import (
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/connector/crosssignalconnector"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/require"
)

func TestJoinCompositeKeys(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name, left, right string
		matches           int
	}{
		{"distinct", "a", "b\x00c", 0}, {"equal", "a\x00b", "c", 1}, {"empty", "", "", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			metrics := metricResult(1)
			attrs := metrics.GetMetrics().GetSeries()[0].GetAttributes()
			qdata.AttrPutString(attrs, "x", "a\x00b")
			qdata.AttrPutString(attrs, "y", "c")

			logs := logResult("api")
			labels := logs.GetLogs().GetRecords()[0].GetAttributes()
			qdata.AttrPutString(labels, "x", test.left)
			qdata.AttrPutString(labels, "y", test.right)

			sut := crosssignalconnector.New(map[qdata.Signal]pipeline.Handler{
				qdata.SignalMetrics: &fakeHandler{result: metrics, err: nil, seen: nil},
				qdata.SignalLogs:    &fakeHandler{result: logs, err: nil, seen: nil},
			})

			lhs, rhs := qdata.SelectNode(qdata.SignalMetrics, nil), qdata.SelectNode(qdata.SignalLogs, nil)
			for _, operator := range []qdata.BinOp{qdata.BinAnd, qdata.BinUnless} {
				plan := qdata.Plan(qdata.BinaryNode(operator, lhs, rhs, &qdata.VectorMatch{On: []string{"x", "y"}}))
				result, err := sut.Dispatch(t.Context(), &qdata.Query{Plan: plan})
				require.NoError(t, err)

				want := test.matches
				if operator == qdata.BinUnless {
					want = 1 - want
				}

				require.Len(t, result.GetTable().GetRows(), want)
			}
		})
	}
}
