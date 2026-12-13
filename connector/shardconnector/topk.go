package shardconnector

import (
	"cmp"
	"container/heap"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

type candidate struct {
	series  *qdata.MetricSeries
	point   *qdata.MetricPoint
	ordinal int
}

// Higher values win. For ties, preserve target ID and backend series order.
func rank(left, right candidate) int {
	order := cmp.Compare(right.point.GetValue().GetDoubleValue(), left.point.GetValue().GetDoubleValue())
	if order == 0 {
		return cmp.Compare(left.ordinal, right.ordinal)
	}

	return order
}

// The lowest-ranked retained element is at the root.
type candidates []candidate

func (c *candidates) Len() int { return len(*c) }

func (c *candidates) Less(i, j int) bool { return rank((*c)[i], (*c)[j]) > 0 }

func (c *candidates) Swap(i, j int) { (*c)[i], (*c)[j] = (*c)[j], (*c)[i] }

func (c *candidates) Push(value any) {
	item, _ := value.(candidate)
	*c = append(*c, item)
}

func (c *candidates) Pop() any {
	last := len(*c) - 1
	item := (*c)[last]
	*c = (*c)[:last]

	return item
}

// A winning point must not keep an entire backend vector alive. Reuse a
// detached header for the same series across all its evaluation timestamps.
type rankingSource struct {
	input  *qdata.MetricSeries
	header *qdata.MetricSeries
}

func (c *candidates) offer(source *rankingSource, point *qdata.MetricPoint, ordinal, limit int) {
	item := candidate{series: nil, point: point, ordinal: ordinal}
	if limit == 0 || len(*c) == limit && rank(item, (*c)[0]) >= 0 {
		return
	}

	if source.header == nil {
		source.header = rankingHeader(source.input)
	}

	item.series = source.header

	item.point = proto.CloneOf(point)
	if len(*c) < limit {
		heap.Push(c, item)
	} else {
		(*c)[0] = item
		heap.Fix(c, 0)
	}
}

func (c *candidates) sorted() candidates {
	slices.SortFunc(*c, rank)

	return *c
}

func rankingHeader(input *qdata.MetricSeries) *qdata.MetricSeries {
	header := &qdata.MetricSeries{
		Name: input.GetName(), Type: input.GetType(), Attributes: proto.CloneOf(input.GetAttributes()),
		TemporalAggregation: input.GetTemporalAggregation(), GroupAggregation: input.GetGroupAggregation(),
		Step: proto.CloneOf(input.GetStep()),
	}

	edges := input.GetTemporalBoundaries()
	if len(edges) > 0 {
		header.TemporalBoundaries = make([]*timestamppb.Timestamp, len(edges))
		for i, edge := range edges {
			header.TemporalBoundaries[i] = proto.CloneOf(edge)
		}
	}

	return header
}
