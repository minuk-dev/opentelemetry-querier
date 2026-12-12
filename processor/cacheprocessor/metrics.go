package cacheprocessor

import (
	"math"
	"reflect"
	"strings"
	"unicode/utf8"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// metricSnapshot is an immutable representation of an instant vector. It
// stores scalars and owned strings only. Protobuf messages are never shared
// between hits, even for timestamps or oneof wrappers.
type metricSnapshot struct {
	rows   []metricRow
	labels []label
}

type metricRow struct {
	name       string
	seconds    int64
	number     float64
	nanos      int32
	kind       pb.MetricType
	labelCount int
}

type label struct{ key, value string }

func (l label) valid() bool { return utf8.ValidString(l.key) && utf8.ValidString(l.value) }

// Prefer the ordinary protobuf codec for small results. For a large vector,
// account for backing arrays and copied strings before retaining a snapshot.
func snapshotMetrics(result *qdata.Result, limit int) (*metricSnapshot, int) {
	const minSeries = 64

	input := result.GetMetrics().GetSeries()
	if len(input) < minSeries || result.GetSignal() != qdata.SignalMetrics || result.GetFeedback() != nil {
		return nil, 0
	}

	size, count := vectorLayout(input, limit)
	if size == 0 {
		return nil, 0
	}

	snap := &metricSnapshot{rows: make([]metricRow, len(input)), labels: make([]label, 0, count)}
	for index, series := range input {
		point := series.GetPoints()[0]
		stamp := point.GetEnd()
		attrs := series.GetAttributes().GetValues()

		snap.rows[index] = metricRow{name: strings.Clone(series.GetName()), kind: series.GetType(),
			seconds: stamp.GetSeconds(), nanos: stamp.GetNanos(), number: point.GetValue().GetDoubleValue(),
			labelCount: len(attrs)}
		for _, attr := range attrs {
			pair := label{key: attr.GetKey(), value: attr.GetValue().GetStringValue()}

			size += len(pair.key) + len(pair.value)
			if size > limit || !pair.valid() {
				return nil, 0
			}

			snap.labels = append(snap.labels, label{key: strings.Clone(pair.key), value: strings.Clone(pair.value)})
		}
	}
	// One check on admission covers exemplars, unknown fields, non-string
	// labels, missing values and future schema additions without a field list.
	if !proto.Equal(result, snap.restore()) {
		return nil, 0
	}

	return snap, size
}

// Allocate contiguous, caller-owned message storage. Restrict slice capacities
// so appending a label or point cannot overwrite another series.
type rowStorage struct {
	series     qdata.MetricSeries
	attrs      qdata.KeyValueList
	point      qdata.MetricPoint
	start, end timestamppb.Timestamp
	value      qdata.Value
	number     pb.Value_DoubleValue
}

type labelStorage struct {
	pair  qdata.KeyValue
	value qdata.Value
	text  pb.Value_StringValue
}

func (s *metricSnapshot) restore() *qdata.Result {
	rows := make([]rowStorage, len(s.rows))
	series := make([]*qdata.MetricSeries, len(rows))
	points := make([]*qdata.MetricPoint, len(rows))
	labels := make([]labelStorage, len(s.labels))

	attrs := make([]*qdata.KeyValue, len(labels))
	for index, source := range s.labels {
		entry := &labels[index]
		entry.text.StringValue = source.value
		entry.value.Value = &entry.text
		entry.pair.Key = source.key
		entry.pair.Value = &entry.value
		attrs[index] = &entry.pair
	}

	for index, source := range s.rows {
		row := &rows[index]
		row.start.Seconds, row.end.Seconds = source.seconds, source.seconds
		row.start.Nanos, row.end.Nanos = source.nanos, source.nanos
		row.number.DoubleValue = source.number
		row.value.Value = &row.number
		row.point.Start, row.point.End, row.point.Value = &row.start, &row.end, &row.value
		points[index] = &row.point
		row.attrs.Values = attrs[:source.labelCount:source.labelCount]
		attrs = attrs[source.labelCount:]
		row.series.Name, row.series.Type = source.name, source.kind
		row.series.Attributes = &row.attrs
		row.series.Points = points[index : index+1 : index+1]
		series[index] = &row.series
	}

	return &qdata.Result{Signal: qdata.SignalMetrics, Data: &pb.Result_Metrics{Metrics: &qdata.Metrics{Series: series}}}
}

// Reject layouts that cannot fit before allocating the backing arrays.
func vectorLayout(input []*qdata.MetricSeries, limit int) (int, int) {
	size := reflect.TypeFor[metricSnapshot]().Size()
	count := 0

	for _, series := range input {
		// The vector path bypasses proto.Marshal, so enforce its string contract.
		if len(series.GetPoints()) != 1 || series.GetAttributes() == nil || !utf8.ValidString(series.GetName()) {
			return 0, 0
		}

		count += len(series.GetAttributes().GetValues())
		size += uintptr(len(series.GetName()))
	}

	size += uintptr(len(input))*reflect.TypeFor[metricRow]().Size() + uintptr(count)*reflect.TypeFor[label]().Size()
	if size > math.MaxInt {
		return 0, 0
	}

	if int(size) > limit {
		return 0, 0
	}

	return int(size), count
}
