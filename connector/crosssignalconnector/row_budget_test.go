package crosssignalconnector_test

import (
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/connector/crosssignalconnector"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestConfiguredJoinRowBudgets(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name              string
		left, right, want int
	}{
		{"left exact", 2, 1, 2}, {"right exact", 1, 2, 2},
		{"left over", 3, 1, 0}, {"right over", 1, 3, 0}, {"expanded over", 2, 2, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			left, right := metricResult(1), logResult("api")
			for i := 1; i < test.left; i++ {
				left.GetMetrics().Series = append(left.GetMetrics().Series, metricResult(float64(i)).GetMetrics().GetSeries()[0])
			}

			for i := 1; i < test.right; i++ {
				right.GetLogs().Records = append(right.GetLogs().Records, logResult("api").GetLogs().GetRecords()[0])
			}

			targets := map[qdata.Signal]pipeline.Handler{
				qdata.SignalMetrics: &fakeHandler{result: left, err: nil, seen: nil},
				qdata.SignalLogs:    &fakeHandler{result: right, err: nil, seen: nil},
			}

			var settings component.Settings

			cfg := &crosssignalconnector.Config{MaxRows: 2}
			worker, err := crosssignalconnector.NewFactory().CreateConnector(t.Context(), settings, cfg, targets)
			require.NoError(t, err)

			result, err := worker.Dispatch(t.Context(), &qdata.Query{Plan: joinPlan("job")})
			if test.want == 0 {
				require.Error(t, err)
				require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))
				require.Nil(t, result)

				return
			}

			require.NoError(t, err)
			require.Len(t, result.GetTable().GetRows(), test.want)
		})
	}
}
