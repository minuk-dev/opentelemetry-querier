package shardconnector

import (
	"cmp"
	"context"
	"math"
	"math/bits"
	"slices"
	"time"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"google.golang.org/protobuf/proto"
)

func combine(ctx context.Context, signal qdata.Signal, options *qdata.LogOptions,
	parts []*qdata.Result, reductions []*qdata.Aggregate) (*qdata.Result, error) {
	out := &qdata.Result{Signal: signal}

	for _, part := range parts {
		for _, note := range part.GetFeedback().GetNotifications() {
			qdata.Notify(out, note.GetSeverity(), note.GetCode(), note.GetMessage(), note.GetSource())
		}
	}

	if signal == qdata.SignalLogs {
		logs, err := mergeLogs(parts, options)
		if err != nil {
			return nil, err
		}

		out.Data = &pb.Result_Logs{Logs: logs}

		return out, nil
	}

	metrics := new(qdata.Metrics)

	for _, part := range parts {
		if part.GetMetrics() == nil {
			return nil, invalidResult()
		}

		metrics.Series = append(metrics.Series, part.GetMetrics().GetSeries()...)
	}

	for _, agg := range reductions {
		series, err := reduce(ctx, metrics.GetSeries(), agg)
		if err != nil {
			return nil, err
		}

		metrics.Series = series
	}

	out.Data = &pb.Result_Metrics{Metrics: metrics}

	return out, nil
}

func invalidResult() error {
	return qerror.New(qerror.CodeUnavailable, "shard: incomplete or incompatible backend result")
}

func mergeLogs(parts []*qdata.Result, options *qdata.LogOptions) (*qdata.Logs, error) {
	logs := new(qdata.Logs)
	completeMetadata := true

	for _, part := range parts {
		meta := part.GetLogs().GetSearchMetadata()
		if part.GetLogs() == nil || meta.GetTimedOut() || meta.GetShards().GetFailed() > 0 {
			return nil, invalidResult()
		}

		logs.Records = append(logs.Records, part.GetLogs().GetRecords()...)

		if meta == nil {
			completeMetadata = false
		} else {
			mergeSearchMetadata(logs, meta)
		}
	}

	// A total from a subset of shards cannot describe the combined result.
	if !completeMetadata {
		logs.SearchMetadata = nil
	}

	slices.SortStableFunc(logs.Records, func(left, right *qdata.LogRecord) int {
		order := left.GetStart().AsTime().Compare(right.GetStart().AsTime())
		if options.GetDirection() == "forward" {
			return order
		}

		return -order
	})

	if limit := options.GetLimit(); limit > 0 && limit < int64(len(logs.Records)) {
		logs.Records = logs.Records[:limit]
	}

	return logs, nil
}

func mergeSearchMetadata(logs *qdata.Logs, part *pb.SearchMetadata) {
	if logs.SearchMetadata == nil {
		logs.SearchMetadata = proto.CloneOf(part)

		return
	}

	meta := logs.SearchMetadata
	if meta.GetTotal() == nil || part.GetTotal() == nil || meta.GetTotal().Value == nil || part.GetTotal().Value == nil {
		meta.Total = nil
	} else {
		*meta.Total.Value += part.GetTotal().GetValue()
		if part.GetTotal().GetRelation() != "eq" {
			meta.Total.Relation = "gte"
		}
	}

	if meta.GetShards() == nil || part.GetShards() == nil {
		meta.Shards = nil

		return
	}

	meta.Shards.Total += part.GetShards().GetTotal()
	meta.Shards.Successful += part.GetShards().GetSuccessful()
	meta.Shards.Skipped += part.GetShards().GetSkipped()
}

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

type sample struct {
	series *qdata.MetricSeries
	point  *qdata.MetricPoint
}

func (s sample) number() float64 { return s.point.GetValue().GetDoubleValue() }

// Collect input points by evaluation timestamp and grouping labels. Never
// prune local winners before completing an inner global aggregation.
func reduce(ctx context.Context, input []*qdata.MetricSeries, agg *qdata.Aggregate) ([]*qdata.MetricSeries, error) {
	groups := map[group][]sample{}

	var order []group

	for _, series := range input {
		if ctx.Err() != nil {
			return nil, qerror.UpstreamTransportError(ctx.Err())
		}

		labels, err := groupKey(series, agg)
		if err != nil {
			return nil, err
		}

		for _, point := range series.GetPoints() {
			_, numeric := point.GetValue().GetValue().(*pb.Value_DoubleValue)
			if !numeric || !point.GetEnd().IsValid() {
				return nil, invalidResult()
			}

			key := group{labels: labels, stamp: point.GetEnd().AsTime()}
			if len(groups[key]) == 0 {
				order = append(order, key)
			}

			groups[key] = append(groups[key], sample{series: series, point: point})
		}
	}

	slices.SortStableFunc(order, func(left, right group) int { return left.stamp.Compare(right.stamp) })

	return evaluate(ctx, agg, groups, order)
}

// Length-delimited protobuf fields avoid delimiter collisions in label values.
func groupKey(series *qdata.MetricSeries, agg *qdata.Aggregate) (string, error) {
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
			labels.Values = append(labels.Values, proto.CloneOf(attr))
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
	ctx context.Context, agg *qdata.Aggregate, groups map[group][]sample, order []group,
) ([]*qdata.MetricSeries, error) {
	byGroup := map[string]*qdata.MetricSeries{}
	winners := map[*qdata.MetricSeries]*qdata.MetricSeries{}

	var output []*qdata.MetricSeries

	for _, key := range order {
		if ctx.Err() != nil {
			return nil, qerror.UpstreamTransportError(ctx.Err())
		}

		bucket := groups[key]
		if agg.GetOp() == qdata.AggTopK {
			for _, winner := range topK(bucket, int(agg.GetParam())) {
				series := winners[winner.series]
				if series == nil {
					series = &qdata.MetricSeries{
						Name: winner.series.GetName(), Attributes: winner.series.GetAttributes(), Type: winner.series.GetType(),
					}
					winners[winner.series] = series
					output = append(output, series)
				}

				series.Points = append(series.Points, winner.point)
			}

			continue
		}

		series := byGroup[key.labels]
		if series == nil {
			series = &qdata.MetricSeries{Attributes: groupLabels(bucket[0].series, agg)}
			byGroup[key.labels] = series
			output = append(output, series)
		}

		stamp := bucket[0].point.GetEnd()
		series.Points = append(series.Points, &qdata.MetricPoint{
			Start: stamp, End: stamp, Value: qdata.Double(fold(agg.GetOp(), bucket)),
		})
	}

	return output, nil
}

func topK(bucket []sample, count int) []sample {
	// Stable input order is by target ID, then by backend series order.
	slices.SortStableFunc(bucket, func(left, right sample) int { return cmp.Compare(right.number(), left.number()) })

	return bucket[:min(count, len(bucket))]
}

func fold(operator qdata.AggOp, bucket []sample) float64 {
	switch operator {
	case qdata.AggCount:
		return float64(len(bucket))
	case qdata.AggSum, qdata.AggAvg:
		divisor := 1.0
		if operator == qdata.AggAvg {
			divisor = float64(len(bucket))
		}

		return total(bucket, divisor)
	}

	value := bucket[0].number()
	for _, item := range bucket[1:] {
		number := item.number()
		if math.IsNaN(value) || operator == qdata.AggMin && number < value || operator == qdata.AggMax && number > value {
			value = number
		}
	}

	return value
}

// Neumaier summation retains small contributions when shard values nearly
// cancel. Only rescale on overflow, so tiny samples keep their precision.
func total(bucket []sample, divisor float64) float64 {
	sum, overflow := compensated(bucket, 1)
	if !overflow {
		return sum / divisor
	}
	// A power of two leaves enough headroom for every finite intermediate.
	scale := math.Ldexp(1, -bits.Len(uint(len(bucket))))
	sum, _ = compensated(bucket, scale)

	return sum / (divisor * scale)
}

func compensated(bucket []sample, scale float64) (float64, bool) {
	var sum, correction float64

	for _, item := range bucket {
		number := item.number() * scale

		next := sum + number
		switch {
		case math.IsInf(next, 0):
			if !math.IsInf(sum, 0) && !math.IsInf(number, 0) {
				return next, true
			}

			correction = 0
		case math.Abs(sum) >= math.Abs(number):
			correction += (sum - next) + number
		default:
			correction += (number - next) + sum
		}

		sum = next
	}

	rounded := sum + correction

	return rounded, math.IsInf(rounded, 0) && !math.IsInf(sum, 0)
}
