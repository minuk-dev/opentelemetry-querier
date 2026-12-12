package shardconnector_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/connector"
	"github.com/minuk-dev/opentelemetry-querier/connector/shardconnector"
	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const east = "metrics/east"
const west = "metrics/west"

func config(t *testing.T) *shardconnector.Config {
	t.Helper()

	cfg, ok := shardconnector.NewFactory().CreateDefaultConfig().(*shardconnector.Config)
	require.True(t, ok)

	cfg.Strategy.Label = "cluster"
	cfg.Strategy.Routes = map[string]string{"seoul": east, "busan": west, "jeju": east}
	cfg.Fallback = "fan_out"

	return cfg
}

func build(
	t *testing.T, factory connector.Factory, cfg *shardconnector.Config, targets map[string]pipeline.Handler,
) connector.Connector {
	t.Helper()

	named, ok := factory.(connector.NamedFactory)
	require.True(t, ok)

	var settings component.Settings

	instance, err := named.CreateNamedConnector(t.Context(), settings, cfg, targets)
	require.NoError(t, err)

	return instance
}

func selectQuery(filter *qdata.Predicate) *qdata.Query {
	return &qdata.Query{Signal: qdata.SignalMetrics, Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, filter))}
}

func match(cluster string, op qdata.MatchOp) *qdata.Predicate {
	return qdata.LeafPredicate(&qdata.LabelMatcher{Name: "cluster", Op: op, Value: cluster})
}

func metrics(series ...*qdata.MetricSeries) *qdata.Result {
	return &qdata.Result{Signal: qdata.SignalMetrics, Data: &pb.Result_Metrics{Metrics: &qdata.Metrics{Series: series}}}
}

func TestRouting(t *testing.T) {
	t.Parallel()

	exact := match("seoul", qdata.MatchEqual)
	for name, predicate := range map[string]*qdata.Predicate{
		"exact": exact, "missing": nil, "unmapped": match("missing", qdata.MatchEqual),
		"regex": match("se.*", qdata.MatchRegexp), "negative": match("busan", qdata.MatchNotEqual),
		"compound": qdata.BoolPredicate(qdata.BoolOr, exact, match("busan", qdata.MatchEqual)),
	} {
		for _, policy := range []string{"fan_out", "reject", "default_shard"} {
			t.Run(name+"/"+policy, func(t *testing.T) {
				t.Parallel()
				cfg := config(t)
				cfg.Fallback = policy
				cfg.DefaultShard = west
				original := selectQuery(predicate)
				original.Range = &qdata.TimeRange{End: timestamppb.New(time.Unix(5, 0))}
				original.LogOptions = &qdata.LogOptions{Limit: 5}
				qdata.SetTenantID(original, "acme")

				var eastCalls, westCalls atomic.Int32

				target := func(counter *atomic.Int32) pipeline.HandlerFunc {
					return func(_ context.Context, child *qdata.Query) (*qdata.Result, error) {
						counter.Add(1)

						if !proto.Equal(original, child) {
							return nil, context.Canceled
						}

						child.LogOptions.Limit = 1
						qdata.SetTenantID(child, "changed")

						return metrics(), nil
					}
				}
				instance := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
					east: target(&eastCalls), west: target(&westCalls),
				})
				_, err := instance.Dispatch(t.Context(), original)
				require.Equal(t, "acme", qdata.TenantID(original))
				require.EqualValues(t, 5, original.GetLogOptions().GetLimit())

				expected := [2]int32{1, 0}
				if name != "exact" {
					expected = map[string][2]int32{"reject": {0, 0}, "fan_out": {1, 1}, "default_shard": {0, 1}}[policy]
				}

				if expected == [2]int32{} {
					require.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
				} else {
					require.NoError(t, err)
				}

				require.Equal(t, expected, [2]int32{eastCalls.Load(), westCalls.Load()})
			})
		}
	}
}

type algorithm struct{}

func (algorithm) Select(_ *qdata.Query, _ []string) []string { return nil }
func (algorithm) Resolve(_ *qdata.Query, _ []string) ([]string, error) {
	return []string{east, east}, nil
}

func TestCustomStrategyAndPolicy(t *testing.T) {
	t.Parallel()

	factory := shardconnector.NewFactoryWithRegistry(shardconnector.Registry{
		Strategies: map[string]shardconnector.Strategy{"custom": algorithm{}},
		Policies:   map[string]shardconnector.Policy{"custom": algorithm{}},
	})
	cfg := config(t)
	cfg.Strategy.Type = "custom"
	cfg.Fallback = "custom"

	var calls atomic.Int32

	target := pipeline.HandlerFunc(func(_ context.Context, _ *qdata.Query) (*qdata.Result, error) {
		calls.Add(1)

		return metrics(), nil
	})
	instance := build(t, factory, cfg, map[string]pipeline.Handler{
		east: target, west: target,
	})
	_, err := instance.Dispatch(t.Context(), selectQuery(match("busan", qdata.MatchEqual)))
	require.NoError(t, err)
	require.EqualValues(t, 1, calls.Load())
}

func TestInvalidConfiguration(t *testing.T) {
	t.Parallel()

	named, ok := shardconnector.NewFactory().(connector.NamedFactory)
	require.True(t, ok)

	target := pipeline.HandlerFunc(func(_ context.Context, _ *qdata.Query) (*qdata.Result, error) {
		return metrics(), nil
	})

	for name, change := range map[string]func(*shardconnector.Config){
		"unknown strategy": func(cfg *shardconnector.Config) { cfg.Strategy.Type = "unknown" },
		"unknown policy":   func(cfg *shardconnector.Config) { cfg.Fallback = "unknown" },
		"missing default":  func(cfg *shardconnector.Config) { cfg.Fallback = "default_shard" },
		"unknown target":   func(cfg *shardconnector.Config) { cfg.Strategy.Routes["jeju"] = "metrics/unknown" },
		"empty label":      func(cfg *shardconnector.Config) { cfg.Strategy.Label = "" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := config(t)
			change(cfg)

			var settings component.Settings

			_, err := named.CreateNamedConnector(t.Context(), settings, cfg, map[string]pipeline.Handler{
				east: target, west: target,
			})
			require.Error(t, err)
		})
	}
}

func TestWorkerFailureCancelsPeer(t *testing.T) {
	t.Parallel()

	ready := make(chan struct{})
	slow := pipeline.HandlerFunc(func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
		close(ready)
		<-ctx.Done()

		return nil, context.Canceled
	})
	failed := pipeline.HandlerFunc(func(_ context.Context, _ *qdata.Query) (*qdata.Result, error) {
		<-ready

		return nil, context.DeadlineExceeded
	})
	instance := build(t, shardconnector.NewFactory(), config(t), map[string]pipeline.Handler{east: slow, west: failed})

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	result, err := instance.Dispatch(ctx, selectQuery(nil))
	require.Nil(t, result)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, ctx.Err())
}

func series(job, cluster string, values ...float64) *qdata.MetricSeries {
	result := &qdata.MetricSeries{
		Name: "up", Attributes: qdata.NewAttrs("job", qdata.Str(job), "cluster", qdata.Str(cluster)),
	}

	for index, value := range values {
		stamp := timestamppb.New(time.Unix(int64(index), 0))
		result.Points = append(result.GetPoints(), &qdata.MetricPoint{Start: stamp, End: stamp, Value: qdata.Double(value)})
	}

	return result
}

func respond(result *qdata.Result) pipeline.HandlerFunc {
	return func(_ context.Context, query *qdata.Query) (*qdata.Result, error) {
		if query.GetPlan().GetRoot().GetSelect() == nil {
			return nil, context.Canceled
		}

		return proto.CloneOf(result), nil
	}
}

func TestBoundsAndUnsupportedPlans(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	cfg.MaxItems = 1
	cfg.Parallelism = 1
	handler := respond(metrics(series("api", "seoul", 1)))
	instance := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{east: handler, west: handler})
	query := selectQuery(nil)
	_, err := instance.Dispatch(t.Context(), query)
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))

	query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggQuantile, nil, nil, 0.5, query.GetPlan().GetRoot()))
	_, err = instance.Dispatch(t.Context(), query)
	require.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
}

func TestIncompleteLogsAreNeverSuccessful(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	cfg.Strategy.Routes = map[string]string{"seoul": "logs/a", "busan": "logs/b"}

	partial := &qdata.Result{Signal: qdata.SignalLogs, Data: &pb.Result_Logs{Logs: &qdata.Logs{
		SearchMetadata: &pb.SearchMetadata{TimedOut: new(true)},
	}}}
	for _, result := range []*qdata.Result{partial, metrics(), nil} {
		worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
			"logs/a": respond(result), "logs/b": respond(result),
		})

		for _, filter := range []*qdata.Predicate{match("seoul", qdata.MatchEqual), nil} {
			query := &qdata.Query{Signal: qdata.SignalLogs, Plan: qdata.Plan(qdata.SelectNode(qdata.SignalLogs, filter))}
			got, err := worker.Dispatch(t.Context(), query)
			require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
			require.Nil(t, got)
		}
	}
}

func TestCombinedByteLimit(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	data := metrics(series("api", "test", 1))
	cfg.MaxBytes = int64(proto.Size(data))
	worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
		east: respond(data), west: respond(data),
	})
	_, err := worker.Dispatch(t.Context(), selectQuery(match("seoul", qdata.MatchEqual)))
	require.NoError(t, err)
	_, err = worker.Dispatch(t.Context(), selectQuery(nil))
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))
}

func TestSignalFactoryAdapter(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	cfg.Strategy.Routes = map[string]string{"seoul": "metrics"}

	var settings component.Settings

	factory := shardconnector.NewFactory()
	worker, err := factory.CreateConnector(t.Context(), settings, cfg, map[qdata.Signal]pipeline.Handler{
		qdata.SignalMetrics: respond(metrics()),
	})
	require.NoError(t, err)
	_, err = worker.Dispatch(t.Context(), selectQuery(nil))
	require.NoError(t, err)
}

func TestReadBudgetAcrossShards(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	cfg.MaxReadBytes = 3
	target := pipeline.HandlerFunc(func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
		_, err := dispatcher.ReadResponseBody(ctx, strings.NewReader("[]"), 0)
		if err != nil {
			return nil, fmt.Errorf("backend: %w", err)
		}

		return metrics(), nil
	})
	worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{east: target, west: target})
	result, err := worker.Dispatch(t.Context(), selectQuery(nil))
	require.Nil(t, result)
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))
	_, err = worker.Dispatch(t.Context(), selectQuery(match("seoul", qdata.MatchEqual)))
	require.NoError(t, err)
}
