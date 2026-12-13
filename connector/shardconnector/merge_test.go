package shardconnector_test

import (
	"context"
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/minuk-dev/opentelemetry-querier/connector/shardconnector"
	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestGlobalReductions(t *testing.T) {
	t.Parallel()
	// The same series split unevenly, uniformly or with an empty shard must
	// give the same per-step result as evaluating all three points together.
	first := series("api", "seoul", 2, 5)
	second := series("api", "jeju", 4, 5)
	third := series("api", "busan", 12, 2)

	for _, test := range []struct {
		name     string
		op       qdata.AggOp
		one, two float64
	}{
		{"avg", qdata.AggAvg, 6, 4}, {"sum", qdata.AggSum, 18, 12}, {"min", qdata.AggMin, 2, 2},
		{"max", qdata.AggMax, 12, 5}, {"count", qdata.AggCount, 3, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			for _, split := range [][2]*qdata.Result{
				{metrics(first, second), metrics(third)}, {metrics(first, second, third), metrics()},
			} {
				worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
					east: respond(split[0]), west: respond(split[1]),
				})
				query := selectQuery(nil)
				query.Context = qdata.ContextRange
				query.Range = &qdata.TimeRange{Start: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(1, 0))}
				query.Step = durationpb.New(time.Second)
				query.Plan = qdata.Plan(qdata.AggregateNode(test.op, []string{"job"}, nil, 0, query.GetPlan().GetRoot()))
				result, err := worker.Dispatch(t.Context(), query)
				require.NoError(t, err)

				rows := result.GetMetrics().GetSeries()
				require.Len(t, rows, 1)
				require.Len(t, rows[0].GetPoints(), 2)
				require.InDelta(t, test.one, rows[0].GetPoints()[0].GetValue().GetDoubleValue(), 1e-9)
				require.InDelta(t, test.two, rows[0].GetPoints()[1].GetValue().GetDoubleValue(), 1e-9)
				require.Len(t, rows[0].GetAttributes().GetValues(), 1)
			}
		})
	}
}

func TestTopKAfterGlobalSum(t *testing.T) {
	t.Parallel()
	worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
		east: respond(metrics(series("first", "seoul", 10), series("shared", "seoul", 6))),
		west: respond(metrics(series("other", "busan", 9), series("shared", "busan", 6))),
	})
	query := selectQuery(nil)
	inner := qdata.AggregateNode(qdata.AggSum, nil, []string{"cluster"}, 0, query.GetPlan().GetRoot())
	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggTopK, nil, nil, 1, inner))
	result, err := worker.Dispatch(t.Context(), query)
	require.NoError(t, err)

	rows := result.GetMetrics().GetSeries()
	require.Len(t, rows, 1)
	label, found := qdata.AttrGet(rows[0].GetAttributes(), "job")
	require.True(t, found)
	require.Equal(t, "shared", label.GetStringValue())
	require.InDelta(t, 12, rows[0].GetPoints()[0].GetValue().GetDoubleValue(), 1e-9)
}

func TestTopKTieBreak(t *testing.T) {
	t.Parallel()
	worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
		east: respond(metrics(series("first", "seoul", 10), series("second", "jeju", 9))),
		west: respond(metrics(series("third", "busan", 9))),
	})
	query := selectQuery(nil)
	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggTopK, nil, nil, 2, query.GetPlan().GetRoot()))
	result, err := worker.Dispatch(t.Context(), query)
	require.NoError(t, err)

	rows := result.GetMetrics().GetSeries()
	require.Len(t, rows, 2)
	label, found := qdata.AttrGet(rows[1].GetAttributes(), "job")
	require.True(t, found)
	require.Equal(t, "second", label.GetStringValue())
}

func TestLogLimitAfterMerge(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	cfg.Strategy.Routes = map[string]string{"seoul": "logs/a", "busan": "logs/b"}
	logs := func(second int64) *qdata.Result {
		stamp := timestamppb.New(time.Unix(second, 0))
		record := &qdata.LogRecord{Start: stamp, End: stamp}

		return &qdata.Result{
			Signal: qdata.SignalLogs, Data: &pb.Result_Logs{Logs: &qdata.Logs{Records: []*qdata.LogRecord{record}}},
		}
	}
	worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
		"logs/a": respond(logs(2)), "logs/b": respond(logs(1)),
	})

	for direction, want := range map[string]int64{"forward": 1, "backward": 2} {
		query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalLogs, nil)),
			LogOptions: &qdata.LogOptions{Direction: direction, Limit: 1}}
		result, err := worker.Dispatch(t.Context(), query)
		require.NoError(t, err)
		require.Len(t, result.GetLogs().GetRecords(), 1)
		require.Equal(t, want, result.GetLogs().GetRecords()[0].GetStart().GetSeconds())
	}
}

func TestImplicitTimeAcrossShards(t *testing.T) {
	t.Parallel()
	// Simulate storage choosing its own evaluation time if no timestamp was supplied.
	backend := func(seconds int64) pipeline.HandlerFunc {
		return func(_ context.Context, child *qdata.Query) (*qdata.Result, error) {
			stamp := child.GetRange().GetEnd()
			if stamp == nil {
				stamp = timestamppb.New(time.Unix(seconds, 0))
			} else if qdata.Metadata(child, qdata.MetadataImplicitEvaluationTime) == "" {
				return nil, context.Canceled
			}

			data := series("api", "test", 1)
			data.Points[0].End = stamp

			return metrics(data), nil
		}
	}
	worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
		east: backend(1), west: backend(2),
	})
	query := selectQuery(nil)
	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggSum, nil, nil, 0, query.GetPlan().GetRoot()))
	result, err := worker.Dispatch(t.Context(), query)
	require.NoError(t, err)
	require.Nil(t, query.GetRange())

	points := result.GetMetrics().GetSeries()[0].GetPoints()
	require.Len(t, points, 1)
	require.InDelta(t, 2, points[0].GetValue().GetDoubleValue(), 1e-9)
}

func TestMetadataNeedsEveryShard(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	cfg.Strategy.Routes = map[string]string{"seoul": "logs/a", "busan": "logs/b"}
	counted := &qdata.Logs{
		SearchMetadata: &pb.SearchMetadata{Total: &pb.SearchTotal{Value: proto.Int64(2), Relation: "eq"}},
	}

	target := func(logs *qdata.Logs) pipeline.HandlerFunc {
		return respond(&qdata.Result{Signal: qdata.SignalLogs, Data: &pb.Result_Logs{Logs: logs}})
	}
	for _, pair := range [][2]*qdata.Logs{{counted, {}}, {{}, counted}} {
		worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
			"logs/a": target(pair[0]), "logs/b": target(pair[1]),
		})
		query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalLogs, nil))}
		result, err := worker.Dispatch(t.Context(), query)
		require.NoError(t, err)
		require.Nil(t, result.GetLogs().GetSearchMetadata().GetTotal())
	}
}

func TestWideMetricReductions(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name                      string
		op                        qdata.AggOp
		left, middle, right, want float64
	}{
		{"cancellation", qdata.AggSum, 1e16, 1, -1e16, 1},
		{"large average", qdata.AggAvg, math.MaxFloat64, math.MaxFloat64, 0, math.MaxFloat64 * (2.0 / 3.0)},
		{"overflow then cancel", qdata.AggAvg, math.MaxFloat64, math.MaxFloat64, -math.MaxFloat64, math.MaxFloat64 / 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
				east: respond(metrics(series("a", "seoul", test.left), series("b", "seoul", test.middle))),
				west: respond(metrics(series("c", "busan", test.right))),
			})
			query := selectQuery(nil)
			query.Plan = qdata.Plan(qdata.AggregateNode(test.op, nil, nil, 0, query.GetPlan().GetRoot()))
			result, err := worker.Dispatch(t.Context(), query)
			require.NoError(t, err)

			got := result.GetMetrics().GetSeries()[0].GetPoints()[0].GetValue().GetDoubleValue()
			require.InEpsilon(t, test.want, got, 1e-14)
		})
	}
}

func TestInvalidGroupingLabelFails(t *testing.T) {
	t.Parallel()
	worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
		east: respond(metrics(series(string([]byte{0xff}), "seoul", 1))),
		west: respond(metrics(series("api", "busan", 2))),
	})
	query := selectQuery(nil)
	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggSum, []string{"job"}, nil, 0, query.GetPlan().GetRoot()))
	result, err := worker.Dispatch(t.Context(), query)
	require.Error(t, err)
	require.Nil(t, result)
	require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
}

func TestTopKReplacementAndEmptySelection(t *testing.T) {
	t.Parallel()
	worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
		east: respond(metrics(series("a", "east", math.NaN()), series("b", "east", 3))),
		west: respond(metrics(series("c", "west", 3), series("d", "west", 4))),
	})

	for count, want := range map[int][]string{0: {}, 1: {"d"}, 2: {"d", "b"}, 4: {"d", "b", "c", "a"}} {
		query := selectQuery(nil)
		query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggTopK, nil, nil, float64(count), query.GetPlan().GetRoot()))
		result, err := worker.Dispatch(t.Context(), query)
		require.NoError(t, err)

		rows := result.GetMetrics().GetSeries()
		require.Len(t, rows, len(want))

		for index, label := range want {
			attr, ok := qdata.AttrGet(rows[index].GetAttributes(), "job")
			require.True(t, ok)
			require.Equal(t, label, attr.GetStringValue())
		}
	}
}

func TestGroupingDoesNotMutateSource(t *testing.T) {
	t.Parallel()

	source := series("api", "east", 1)
	qdata.AttrPutString(source.Attributes, "__name__", "original")

	target := pipeline.HandlerFunc(func(context.Context, *qdata.Query) (*qdata.Result, error) {
		return metrics(source), nil
	})
	worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
		east: target, west: respond(metrics()),
	})
	query := selectQuery(nil)
	keys := []string{"job", "__name__"}
	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggSum, keys, nil, 0, query.GetPlan().GetRoot()))
	result, err := worker.Dispatch(t.Context(), query)
	require.NoError(t, err)
	qdata.AttrPutString(result.GetMetrics().GetSeries()[0].GetAttributes(), "job", "changed")

	for key, want := range map[string]string{"job": "api", "__name__": "original"} {
		value, ok := qdata.AttrGet(source.GetAttributes(), key)
		require.True(t, ok)
		require.Equal(t, want, value.GetStringValue())
	}
}

func TestDefaultLogDirectionBeforeLimiting(t *testing.T) {
	t.Parallel()

	cfg := config(t)
	cfg.Strategy.Routes = map[string]string{"seoul": "logs/a", "busan": "logs/b"}
	// This backend is configured to select the oldest entry by default.
	leaf := func(oldest, newest int64) pipeline.HandlerFunc {
		return func(_ context.Context, child *qdata.Query) (*qdata.Result, error) {
			second := oldest
			if child.GetLogOptions().GetDirection() == "backward" {
				second = newest
			}

			stamp := timestamppb.New(time.Unix(second, 0))
			row := &qdata.LogRecord{Start: stamp, End: stamp}

			return &qdata.Result{
				Signal: qdata.SignalLogs, Data: &pb.Result_Logs{Logs: &qdata.Logs{Records: []*qdata.LogRecord{row}}},
			}, nil
		}
	}

	worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
		"logs/a": leaf(1, 8), "logs/b": leaf(2, 7),
	})

	for _, test := range []struct {
		filter *qdata.Predicate
		want   int64
	}{
		{nil, 8}, {match("seoul", qdata.MatchEqual), 1},
	} {
		query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalLogs, test.filter)),
			LogOptions: &qdata.LogOptions{Limit: 1}}
		result, err := worker.Dispatch(t.Context(), query)
		require.NoError(t, err)
		require.Len(t, result.GetLogs().GetRecords(), 1)
		require.Equal(t, test.want, result.GetLogs().GetRecords()[0].GetStart().GetSeconds())
		require.Empty(t, query.GetLogOptions().GetDirection())
	}
}

func TestLogTieUsesTargetOrder(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	cfg.Strategy.Routes = map[string]string{"seoul": "logs/a", "busan": "logs/b"}
	cfg.Parallelism = 2
	ready := make(chan struct{})
	leaf := func(name string) pipeline.HandlerFunc {
		return func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
			if name == "a" {
				select {
				case <-ready:
				case <-ctx.Done():
					return nil, qerror.UpstreamTransportError(ctx.Err())
				}
			} else {
				close(ready)
			}

			row := &qdata.LogRecord{Start: timestamppb.New(time.Unix(7, 0)), Body: qdata.Str(name)}

			return &qdata.Result{Signal: qdata.SignalLogs,
				Data: &pb.Result_Logs{Logs: &qdata.Logs{Records: []*qdata.LogRecord{row}}}}, nil
		}
	}
	worker := build(t, shardconnector.NewFactory(), cfg,
		map[string]pipeline.Handler{"logs/a": leaf("a"), "logs/b": leaf("b")})

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalLogs, nil)),
		LogOptions: &qdata.LogOptions{Limit: 1}}
	result, err := worker.Dispatch(ctx, query)
	require.NoError(t, err)
	require.Len(t, result.GetLogs().GetRecords(), 1)
	require.Equal(t, "a", result.GetLogs().GetRecords()[0].GetBody().GetStringValue())
}

func TestTopKRetainsRollup(t *testing.T) {
	t.Parallel()

	source := series("api", "seoul", 7, 2, 8)
	source.TemporalAggregation = "sum"
	source.GroupAggregation = "max"
	source.Step = durationpb.New(time.Second)
	source.TemporalBoundaries = []*timestamppb.Timestamp{
		timestamppb.New(time.Unix(0, 0)), timestamppb.New(time.Unix(3, 0)),
	}
	worker := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{
		east: pipeline.HandlerFunc(func(context.Context, *qdata.Query) (*qdata.Result, error) {
			return metrics(source), nil
		}),
		west: respond(metrics(series("api", "busan", 7, 6, 1))),
	})
	query := selectQuery(match("seoul", qdata.MatchEqual))
	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggTopK, nil, nil, 1, query.GetPlan().GetRoot()))
	direct, err := worker.Dispatch(t.Context(), query)
	require.NoError(t, err)
	require.True(t, proto.Equal(source, direct.GetMetrics().GetSeries()[0]))

	want := proto.CloneOf(source)
	want.Points = []*qdata.MetricPoint{want.GetPoints()[0], want.GetPoints()[2]}
	query = selectQuery(nil)
	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggTopK, nil, nil, 1, query.GetPlan().GetRoot()))
	result, err := worker.Dispatch(t.Context(), query)
	require.NoError(t, err)

	rows := result.GetMetrics().GetSeries()
	require.Len(t, rows, 2)
	require.Len(t, rows[1].GetPoints(), 1)

	source.Step.Seconds = 9
	source.TemporalBoundaries[0].Seconds = 42
	source.Attributes.Reset()
	source.Points[0].Reset()
	require.True(t, proto.Equal(want, rows[0]), "got %v", rows[0])
}
