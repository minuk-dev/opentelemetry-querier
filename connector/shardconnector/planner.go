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
