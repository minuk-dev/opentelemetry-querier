package shardconnector

import (
	"cmp"
	"context"
	"math"
	"slices"
	"time"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func supported(agg *qdata.Aggregate) bool {
	if len(agg.GetBy()) != 0 && len(agg.GetWithout()) != 0 {
		return false
	}

	switch {
	case slices.Contains([]qdata.AggOp{
		qdata.AggSum, qdata.AggCount, qdata.AggMin, qdata.AggMax, qdata.AggAvg,
	}, agg.GetOp()):
		return true
	case agg.GetOp() == qdata.AggTopK:
		count := agg.GetParam()

		return count >= 0 && count < math.MaxInt32 && math.Trunc(count) == count
	default:
		return false
	}
}

type group struct {
	labels string
	stamp  time.Time
}

type bucket struct {
	aggregate accumulator
	best      candidates
}

func (b *bucket) add(agg *qdata.Aggregate, source *rankingSource, point *qdata.MetricPoint) {
	if agg.GetOp() == qdata.AggTopK {
		b.best.offer(source, point, b.aggregate.count, int(agg.GetParam()))
		b.aggregate.count++

		return
	}

	b.aggregate.add(agg.GetOp(), point.GetValue().GetDoubleValue())
}

// Collect input points by evaluation timestamp and grouping labels. Never
// prune local winners before completing an inner global aggregation.
type reduction struct {
	agg    *qdata.Aggregate
	groups map[group]*bucket
	order  []group
}

func newReduction(agg *qdata.Aggregate) *reduction {
	return &reduction{agg: agg, groups: make(map[group]*bucket), order: nil}
}

func (r *reduction) add(ctx context.Context, input []*qdata.MetricSeries) error {
	for _, series := range input {
		if ctx.Err() != nil {
			return qerror.UpstreamTransportError(ctx.Err())
		}

		labels, err := groupKey(series, r.agg)
		if err != nil {
			return err
		}

		source := rankingSource{input: series, header: nil}
		for _, point := range series.GetPoints() {
			_, numeric := point.GetValue().GetValue().(*pb.Value_DoubleValue)
			if !numeric || !point.GetEnd().IsValid() {
				return invalidResult()
			}

			key := group{labels: labels, stamp: point.GetEnd().AsTime()}

			state := r.groups[key]
			if state == nil {
				state = new(bucket)

				r.groups[key] = state
				r.order = append(r.order, key)
			}

			state.add(r.agg, &source, point)
		}
	}

	return nil
}

func (r *reduction) finish(ctx context.Context) ([]*qdata.MetricSeries, error) {
	slices.SortStableFunc(r.order, func(left, right group) int { return left.stamp.Compare(right.stamp) })

	return evaluate(ctx, r.agg, r.groups, r.order)
}

// Length-delimited protobuf fields avoid delimiter collisions in label values.
func groupKey(series *qdata.MetricSeries, agg *qdata.Aggregate) (string, error) {
	if len(agg.GetBy()) == 0 && len(agg.GetWithout()) == 0 {
		return "", nil
	}

	labels := groupLabels(series, agg)

	encoded, err := proto.Marshal(labels)
	if err != nil {
		return "", invalidResult()
	}

	return string(encoded), nil
}

func groupLabels(series *qdata.MetricSeries, agg *qdata.Aggregate) *qdata.KeyValueList {
	labels := new(qdata.KeyValueList)
	without := agg.GetWithout()

	for _, attr := range series.GetAttributes().GetValues() {
		name := attr.GetKey()

		keep := slices.Contains(agg.GetBy(), name)
		if len(without) > 0 {
			keep = name != "__name__" && !slices.Contains(without, name)
		}

		if keep {
			// Temporary keys borrow values only until marshal. AttrPutString
			// may overwrite an existing __name__, so it always needs a copy.
			if name == "__name__" {
				attr = proto.CloneOf(attr)
			}

			labels.Values = append(labels.Values, attr)
		}
	}

	if series.GetName() != "" && slices.Contains(agg.GetBy(), "__name__") {
		qdata.AttrPutString(labels, "__name__", series.GetName())
	}

	slices.SortFunc(labels.Values, func(left, right *pb.KeyValue) int {
		return cmp.Compare(left.GetKey(), right.GetKey())
	})

	return labels
}

func evaluate(
	ctx context.Context, agg *qdata.Aggregate, groups map[group]*bucket, order []group,
) ([]*qdata.MetricSeries, error) {
	byGroup := map[string]*qdata.MetricSeries{}
	winners := map[*qdata.MetricSeries]*qdata.MetricSeries{}

	var output []*qdata.MetricSeries

	for _, key := range order {
		if ctx.Err() != nil {
			return nil, qerror.UpstreamTransportError(ctx.Err())
		}

		state := groups[key]
		if agg.GetOp() == qdata.AggTopK {
			for _, winner := range state.best.sorted() {
				series := winners[winner.series]
				if series == nil {
					series = winner.series
					winners[winner.series] = series
					output = append(output, series)
				}

				series.Points = append(series.Points, winner.point)
			}

			continue
		}

		series := byGroup[key.labels]
		if series == nil {
			// Reconstruct output labels once from the canonical key. Retaining
			// even one input series per group would pin entire range responses.
			attrs := new(qdata.KeyValueList)

			err := proto.Unmarshal([]byte(key.labels), attrs)
			if err != nil {
				return nil, invalidResult()
			}

			series = &qdata.MetricSeries{Attributes: attrs}
			byGroup[key.labels] = series
			output = append(output, series)
		}

		stamp := timestamppb.New(key.stamp)
		series.Points = append(series.Points, &qdata.MetricPoint{
			Start: stamp, End: stamp, Value: qdata.Double(state.aggregate.value(agg.GetOp())),
		})
	}

	return output, nil
}
