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
	ctx = dispatcher.WithReadBudget(ctx, e.cfg.MaxReadBytes)

	signals := qdata.PlanSignals(query.GetPlan())
	if len(signals) != 1 || signals[0] != e.signal {
		return nil, qerror.New(qerror.CodeInvalidArgument, "shard: incompatible signal")
	}

	names, err := e.route(query)
	if err != nil {
		return nil, err
	}

	err = e.checkLogs(names, query.GetLogOptions())
	if err != nil {
		return nil, err
	}

	if len(names) == 1 {
		result, handleErr := e.targets[names[0]].Handle(ctx, proto.CloneOf(query))
		if handleErr != nil {
			return nil, fmt.Errorf("shard %q: %w", names[0], handleErr)
		}

		var budget resultBudget

		err = budget.add(e, result)
		if err != nil {
			return nil, err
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

func (e *Executor) checkLogs(names []string, options *qdata.LogOptions) error {
	if e.signal != qdata.SignalLogs {
		return nil
	}

	for _, name := range names {
		target, ok := e.targets[name].(interface {
			ValidateLogOptions(options *qdata.LogOptions) error
		})
		if ok {
			err := target.ValidateLogOptions(proto.CloneOf(options))
			if err != nil {
				return fmt.Errorf("shard %q: %w", name, err)
			}
		}
	}

	return nil
}

type resultBudget struct {
	items atomic.Int64
	bytes atomic.Int64
}

func (budget *resultBudget) add(executor *Executor, result *qdata.Result) error {
	meta := result.GetLogs().GetSearchMetadata()
	if executor.signal == qdata.SignalMetrics && result.GetMetrics() == nil ||
		executor.signal == qdata.SignalLogs && result.GetLogs() == nil ||
		meta.GetTimedOut() || meta.GetShards().GetFailed() > 0 {
		return invalidResult()
	}

	if budget.items.Add(int64(items(result))) > int64(executor.cfg.MaxItems) {
		return tooLarge()
	}

	if budget.bytes.Add(int64(proto.Size(result))) > executor.cfg.MaxBytes {
		return qerror.New(qerror.CodeResourceExhausted, "shard: combined result exceeds max_bytes")
	}

	return nil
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
		budget  resultBudget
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

				err = budget.add(e, result)
				if err != nil {
					cancel(fmt.Errorf("shard %q: %w", name, err))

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
