package shardconnector

import "github.com/minuk-dev/opentelemetry-querier/qdata"

// Strategy selects target IDs. An empty selection invokes the configured policy.
// The executor derives isolated subqueries from the original authorized query.
type Strategy interface {
	Select(query *qdata.Query, targets []string) []string
}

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
