package shardconnector

import (
	"slices"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"google.golang.org/protobuf/types/known/timestamppb"
)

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

func (e *Executor) plan(child *qdata.Query) ([]*qdata.Aggregate, error) {
	signal := e.signal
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

	if e.cfg.PartialAggregation && len(reductions) > 0 {
		planPartial(child, reductions[0])
	}

	return reductions, nil
}

// Push only the innermost distributive operation. Counts are additive,
// extrema are idempotent. Summing shard-local floating point totals can
// overflow before cross-shard cancellation, and local averages lose weights.
// Ranking must wait for global groups and stable tie-breaking.
func planPartial(child *qdata.Query, global *qdata.Aggregate) {
	local := global.GetOp()
	if local != qdata.AggCount && local != qdata.AggMin && local != qdata.AggMax {
		return
	}

	if local == qdata.AggCount {
		global.Op = qdata.AggSum
	}

	child.Plan = qdata.Plan(qdata.AggregateNode(local, global.GetBy(), global.GetWithout(), 0, child.GetPlan().GetRoot()))
}
