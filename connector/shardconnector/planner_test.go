package shardconnector_test

import (
	"context"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/connector/shardconnector"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func partialTarget(t *testing.T, expected *qdata.Node, rows ...*qdata.MetricSeries) pipeline.HandlerFunc {
	t.Helper()

	return func(_ context.Context, query *qdata.Query) (*qdata.Result, error) {
		assert.True(t, proto.Equal(expected, query.GetPlan().GetRoot()), "leaf plan: %v", query.GetPlan())

		return metrics(rows...), nil
	}
}

func TestGroupedRangePartials(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		operator qdata.AggOp
		one, two float64
	}{
		"count": {qdata.AggCount, 7, 3},
		"min":   {qdata.AggMin, 2, 1},
		"max":   {qdata.AggMax, 5, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := config(t)
			cfg.PartialAggregation = true
			query := selectQuery(nil)
			query.Context = qdata.ContextRange
			query.Range = &qdata.TimeRange{Start: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(1, 0))}
			query.Step = durationpb.New(time.Second)
			inner := qdata.AggregateNode(test.operator, []string{"job"}, nil, 0, query.GetPlan().GetRoot())
			query.Plan = qdata.Plan(inner)
			original := proto.CloneOf(query)
			worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
				east:            partialTarget(t, inner, series("api", "east", 2, 2)),
				west:            partialTarget(t, inner, series("api", "west", 5, 1)),
				"metrics/empty": partialTarget(t, inner),
			})
			result, err := worker.Dispatch(t.Context(), query)
			require.NoError(t, err)
			require.True(t, proto.Equal(query, original))

			rows := result.GetMetrics().GetSeries()
			require.Len(t, rows, 1)
			points := rows[0].GetPoints()
			require.Len(t, points, 2)
			require.InDelta(t, test.one, points[0].GetValue().GetDoubleValue(), 1e-9)
			require.InDelta(t, test.two, points[1].GetValue().GetDoubleValue(), 1e-9)
		})
	}
}

func TestRankOnlyAfterGlobalCount(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	cfg.PartialAggregation = true
	query := selectQuery(match("unknown", qdata.MatchEqual))
	inner := qdata.AggregateNode(qdata.AggCount, nil, []string{"cluster"}, 0, query.GetPlan().GetRoot())
	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggTopK, nil, nil, 1, inner))
	worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
		east: partialTarget(t, inner, series("first", "east", 10), series("shared", "east", 6)),
		west: partialTarget(t, inner, series("other", "west", 9), series("shared", "west", 6)),
	})
	result, err := worker.Dispatch(t.Context(), query)
	require.NoError(t, err)

	rows := result.GetMetrics().GetSeries()
	require.Len(t, rows, 1)
	require.InDelta(t, 12, rows[0].GetPoints()[0].GetValue().GetDoubleValue(), 1e-9)
}

func TestKeepUnsafeReductionsGlobal(t *testing.T) {
	t.Parallel()

	for _, operator := range []qdata.AggOp{qdata.AggAvg, qdata.AggSum, qdata.AggTopK} {
		cfg := config(t)
		cfg.PartialAggregation = true
		query := selectQuery(nil)
		selector := query.GetPlan().GetRoot()
		query.Plan = qdata.Plan(qdata.AggregateNode(operator, nil, nil, 1, selector))
		worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
			east: partialTarget(t, selector, series("api", "east", 2), series("web", "east", 4)),
			west: partialTarget(t, selector, series("api", "west", 12)),
		})
		result, err := worker.Dispatch(t.Context(), query)
		require.NoError(t, err)

		want := map[qdata.AggOp]float64{qdata.AggAvg: 6, qdata.AggSum: 18, qdata.AggTopK: 12}
		rows := result.GetMetrics().GetSeries()
		require.Len(t, rows, 1)
		require.InDelta(t, want[operator], rows[0].GetPoints()[0].GetValue().GetDoubleValue(), 1e-9)
	}
}
