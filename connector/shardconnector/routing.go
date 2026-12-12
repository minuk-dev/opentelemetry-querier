package shardconnector

import "github.com/minuk-dev/opentelemetry-querier/qdata"

// Select prunes only on a provable equality. Other matchers stay on the query.
func (r Routing) Select(query *qdata.Query, _ []string) []string {
	node := query.GetPlan().GetRoot()
	for node.GetAggregate() != nil {
		node = node.GetAggregate().GetInput()
	}

	if node.GetTimeAgg() != nil {
		node = node.GetTimeAgg().GetInput()
	}

	matchers, ok := qdata.FlattenConjunction([]*qdata.Predicate{node.GetSelect().GetFilter()})
	if !ok {
		return nil
	}

	for _, matcher := range matchers {
		if matcher.GetName() == r.Label && matcher.GetOp() == qdata.MatchEqual {
			if name, exists := r.Routes[matcher.GetValue()]; exists {
				return []string{name}
			}
		}
	}

	return nil
}
