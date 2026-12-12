package shardconnector

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Executor plans one logical request and executes the selected leaf pipelines.
type Executor struct {
	dispatcher.Base

	cfg      Config
	signal   qdata.Signal
	targets  map[string]pipeline.Handler
	names    []string
	strategy Strategy
	policy   Policy
}

// Dispatch preserves all request state, including policy-enforced predicates.
// Strip global reductions only on distributed requests, never on a direct route.
func (e *Executor) Dispatch(ctx context.Context, query *qdata.Query) (*qdata.Result, error) {
	signals := qdata.PlanSignals(query.GetPlan())
	if len(signals) != 1 || signals[0] != e.signal {
		return nil, qerror.New(qerror.CodeInvalidArgument, "shard: incompatible signal")
	}

	names, err := e.route(query)
	if err != nil {
		return nil, err
	}

	if len(names) == 1 {
		result, handleErr := e.targets[names[0]].Handle(ctx, proto.CloneOf(query))
		if handleErr != nil {
			return nil, fmt.Errorf("shard %q: %w", names[0], handleErr)
		}

		if items(result) > e.cfg.MaxItems {
			return nil, tooLarge()
		}

		return result, nil
	}

	child := proto.CloneOf(query)
	pinEvaluationTime(child)

	reductions, err := plan(child, e.signal)
	if err != nil {
		return nil, err
	}

	results, err := e.execute(ctx, names, child)
	if err != nil {
		return nil, err
	}

	return combine(ctx, e.signal, query.GetLogOptions(), results, reductions)
}

func (e *Executor) route(query *qdata.Query) ([]string, error) {
	names := e.strategy.Select(proto.CloneOf(query), slices.Clone(e.names))
	if len(names) == 0 {
		fallback, err := e.policy.Resolve(proto.CloneOf(query), slices.Clone(e.names))
		if err != nil {
			return nil, fmt.Errorf("shard policy: %w", err)
		}

		names = fallback
	}

	if len(names) == 0 {
		return nil, qerror.New(qerror.CodeInvalidArgument, "shard: no eligible targets")
	}

	names = slices.Clone(names)
	slices.Sort(names)

	for _, name := range names {
		if e.targets[name] == nil {
			return nil, qerror.New(qerror.CodeInvalidArgument, "shard: unknown target %q", name)
		}
	}

	return slices.Compact(names), nil
}

// Pin implicit instant evaluations once. Otherwise each leaf uses its own
// clock and the final reduction groups points from one query into separate steps.
func pinEvaluationTime(query *qdata.Query) {
	if query.GetContext() != qdata.ContextInstant || query.GetRange().GetEnd() != nil {
		return
	}

	if query.GetRange() == nil {
		query.Range = new(qdata.TimeRange)
	}

	query.Range.End = timestamppb.Now()
	qdata.SetMetadata(query, qdata.MetadataImplicitEvaluationTime, "true")
}

func plan(child *qdata.Query, signal qdata.Signal) ([]*qdata.Aggregate, error) {
	node := child.GetPlan().GetRoot()

	var reductions []*qdata.Aggregate

	for node.GetAggregate() != nil {
		agg := node.GetAggregate()
		if signal != qdata.SignalMetrics || !supported(agg) {
			return nil, qerror.New(qerror.CodeInvalidArgument, "shard: unsupported aggregation %s", agg.GetOp())
		}

		reductions = append(reductions, agg)
		node = agg.GetInput()
	}
	// A per-series time function can be pushed down when a complete series
	// belongs to one shard. Cross-series operations need global evaluation.
	simpleWindow := signal == qdata.SignalMetrics && node.GetTimeAgg().GetInput().GetSelect() != nil
	if node.GetSelect() == nil && !simpleWindow {
		return nil, qerror.New(qerror.CodeInvalidArgument, "shard: unsupported distributed expression")
	}

	child.Plan = qdata.Plan(node)

	slices.Reverse(reductions)

	return reductions, nil
}

func tooLarge() error {
	return qerror.New(qerror.CodeResourceExhausted, "shard: combined result exceeds max_items")
}

func items(result *qdata.Result) int {
	count := len(result.GetLogs().GetRecords())
	for _, series := range result.GetMetrics().GetSeries() {
		count += max(1, len(series.GetPoints()))
	}

	return count
}

func (e *Executor) execute(parent context.Context, names []string, child *qdata.Query) ([]*qdata.Result, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)

	results := make([]*qdata.Result, len(names))

	jobs := make(chan int, len(names))
	for index := range names {
		jobs <- index
	}

	close(jobs)

	var (
		workers sync.WaitGroup
		count   atomic.Int64
	)

	for range min(e.cfg.Parallelism, len(names)) {
		workers.Go(func() {
			for index := range jobs {
				if ctx.Err() != nil {
					return
				}

				name := names[index]

				result, err := e.targets[name].Handle(ctx, proto.CloneOf(child))
				if err != nil {
					cancel(fmt.Errorf("shard %q: %w", name, err))

					return
				}

				if count.Add(int64(items(result))) > int64(e.cfg.MaxItems) {
					cancel(tooLarge())

					return
				}

				results[index] = result
			}
		})
	}

	workers.Wait()

	if parent.Err() != nil {
		return nil, fmt.Errorf("shard: %w", qerror.UpstreamTransportError(parent.Err()))
	}

	err := context.Cause(ctx)
	if err != nil {
		return nil, fmt.Errorf("shard execution: %w", err)
	}

	return results, nil
}
