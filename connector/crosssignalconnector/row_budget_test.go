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
		name, logJob      string
		left, right, want int
	}{
		{"left exact", "api", 2, 1, 2}, {"right exact", "api", 1, 2, 2},
		// The oversized operands have no matching rows. An output-only
		// guard would incorrectly accept both empty joins.
		{"left over", "worker", 3, 1, 0}, {"right over", "worker", 1, 3, 0},
		{"expanded over", "api", 2, 2, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			left, right := metricResult(1), logResult(test.logJob)
			for i := 1; i < test.left; i++ {
				left.GetMetrics().Series = append(left.GetMetrics().Series, metricResult(float64(i)).GetMetrics().GetSeries()[0])
			}

			for i := 1; i < test.right; i++ {
				record := logResult(test.logJob).GetLogs().GetRecords()[0]
				right.GetLogs().Records = append(right.GetLogs().Records, record)
			}

			logs := &fakeHandler{result: right, err: nil, seen: nil}
			targets := map[qdata.Signal]pipeline.Handler{
				qdata.SignalMetrics: &fakeHandler{result: left, err: nil, seen: nil},
				qdata.SignalLogs:    logs,
			}

			var settings component.Settings

			cfg := &crosssignalconnector.Config{MaxRows: 2}
			worker, err := crosssignalconnector.NewFactory().CreateConnector(t.Context(), settings, cfg, targets)
			require.NoError(t, err)

			result, err := worker.Dispatch(t.Context(), &qdata.Query{Plan: joinPlan("job")})
			if test.left > cfg.MaxRows {
				require.Nil(t, logs.seen, "an oversized left input should stop before the second dispatch")
			} else {
				require.NotNil(t, logs.seen)
			}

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
