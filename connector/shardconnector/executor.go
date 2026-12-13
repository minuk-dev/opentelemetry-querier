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

// ValidateInput rejects cross-signal sharding at assembly time.
func (e *Executor) ValidateInput(signal qdata.Signal) error {
	if signal != e.signal {
		return fmt.Errorf("%w: input %s does not match targets %s", errConfig, signal, e.signal)
	}

	return nil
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

	child := proto.CloneOf(query)
	if e.signal == qdata.SignalLogs && len(names) > 1 {
		pinLogDirection(child)
	}

	err = e.checkLogs(names, child.GetLogOptions())
	if err != nil {
		return nil, err
	}

	if len(names) == 1 {
		return e.direct(ctx, names[0], child)
	}

	pinEvaluationTime(child)

	reductions, err := e.plan(child)
	if err != nil {
		return nil, err
	}

	merger := newMerger(e.signal, reductions, child.GetLogOptions())

	err = e.execute(ctx, names, child, merger)
	if err != nil {
		return nil, err
	}

	return merger.finish(ctx)
}

func (e *Executor) direct(ctx context.Context, name string, child *qdata.Query) (*qdata.Result, error) {
	result, handleErr := e.targets[name].Handle(ctx, child)
	if handleErr != nil {
		return nil, fmt.Errorf("shard %q: %w", name, handleErr)
	}

	var budget resultBudget

	err := budget.add(e, result)
	if err != nil {
		return nil, err
	}

	return result, nil
}

// Storage must select candidates in the same order as the global merge.
// Once a leaf applies its limit, the coordinator cannot recover omitted rows.
func pinLogDirection(child *qdata.Query) {
	if child.GetLogOptions() == nil {
		child.LogOptions = new(qdata.LogOptions)
	}

	if child.GetLogOptions().GetDirection() == "" {
		child.LogOptions.Direction = "backward"
	}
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
		invalidSearchMetadata(meta) {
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

// Assign at most one outstanding job per slot. A slot is reused only
// after its previous response has been consumed, in target ID order.
// A failed worker cancels all siblings even when an earlier target is slow.
func (e *Executor) execute(parent context.Context, names []string, child *qdata.Query, merger *resultMerger) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)

	width := min(e.cfg.Parallelism, len(names))
	jobs := make(chan int, width)

	slots := make([]chan *qdata.Result, width)
	for index := range slots {
		slots[index] = make(chan *qdata.Result, 1)
		jobs <- index
	}

	var (
		workers sync.WaitGroup
		budget  resultBudget
	)

	for range width {
		workers.Go(func() {
			for index := range jobs {
				if ctx.Err() != nil {
					return
				}

				result, err := e.fetch(ctx, names[index], child, &budget)
				if err != nil {
					cancel(err)

					return
				}

				slots[index%width] <- result
			}
		})
	}

	err := consume(ctx, len(names), jobs, slots, merger)
	if err != nil {
		cancel(err)
	}

	close(jobs)
	workers.Wait()

	if parent.Err() != nil {
		return fmt.Errorf("shard: %w", qerror.UpstreamTransportError(parent.Err()))
	}

	cause := context.Cause(ctx)
	if cause != nil {
		return fmt.Errorf("shard execution: %w", cause)
	}

	return nil
}

func (e *Executor) fetch(
	ctx context.Context, name string, child *qdata.Query, budget *resultBudget,
) (*qdata.Result, error) {
	result, err := e.targets[name].Handle(ctx, proto.CloneOf(child))
	if err == nil {
		err = budget.add(e, result)
	}

	if err != nil {
		return nil, fmt.Errorf("shard %q: %w", name, err)
	}

	return result, nil
}

func consume(ctx context.Context, count int, jobs chan<- int, slots []chan *qdata.Result, merger *resultMerger) error {
	for index := range count {
		select {
		case <-ctx.Done():
			return nil
		case part := <-slots[index%len(slots)]:
			err := merger.add(ctx, part)
			if err != nil {
				return err
			}
		}
		// At least one job has been taken off the queue for every consumed
		// result, so this send always has space, including during cancellation.
		if next := index + len(slots); next < count {
			jobs <- next
		}
	}

	return nil
}
