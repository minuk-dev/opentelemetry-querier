package shardconnector //nolint:testpackage // Check the retained candidate bound after each input.

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func logFixture(size, seed int) *qdata.Logs {
	rows := &qdata.Logs{SearchMetadata: &pb.SearchMetadata{
		Total: &pb.SearchTotal{Value: new(int64(size)), Relation: "eq"}}}
	for i := range size {
		stamp := timestamppb.New(time.Unix(int64((i*7+seed)%13), 0))
		rows.Records = append(rows.Records, &qdata.LogRecord{Start: stamp, Body: qdata.Str(strconv.Itoa(i + seed*1000))})
	}

	return rows
}

func TestLimitedLogSelection(t *testing.T) {
	t.Parallel()

	for _, direction := range []string{"forward", "backward"} {
		for _, limit := range []int64{0, 1, 11, 1000} {
			selection := new(logSelection)
			selection.options = &qdata.LogOptions{Direction: direction, Limit: limit}

			var all []*qdata.LogRecord

			for i, size := range []int{23, 0, 10, 71, 1} {
				part := logFixture(size, i)
				require.NoError(t, selection.add(t.Context(), part))
				all = append(all, part.GetRecords()...)

				require.LessOrEqual(t, int64(selection.Len()), limit)
			}

			slices.SortStableFunc(all, func(a, b *qdata.LogRecord) int {
				order := a.GetStart().AsTime().Compare(b.GetStart().AsTime())
				if direction == "forward" {
					return order
				}

				return -order
			})

			result := selection.finish()
			require.Equal(t, int64(len(all)), result.GetSearchMetadata().GetTotal().GetValue())

			if limit > 0 {
				all = all[:min(limit, int64(len(all)))]
			}

			require.Len(t, result.GetRecords(), len(all))

			for i, row := range all {
				got := result.GetRecords()[i]
				require.True(t, proto.Equal(row, got))

				if limit > 0 {
					require.NotSame(t, row.GetBody(), got.GetBody())
				}
			}
		}
	}
}

func BenchmarkLogSelection(b *testing.B) {
	for _, shards := range []int{1, 10, 100} {
		b.Run(strconv.Itoa(shards), func(b *testing.B) {
			rows := logFixture(1000, 0)
			options := &qdata.LogOptions{Limit: 1000, Direction: "forward"}

			b.ReportAllocs()

			var out *qdata.Logs

			for b.Loop() {
				selection := new(logSelection)

				selection.options = options
				for range shards {
					err := selection.add(b.Context(), rows)
					if err != nil {
						b.Fatal(err)
					}
				}

				if selection.Len() != 1000 {
					b.Fatal(selection.Len())
				}

				out = selection.finish()
			}

			b.ReportMetric(float64(shards*len(rows.GetRecords())), "input-rows/op")
			b.ReportMetric(float64(len(out.GetRecords())), "retained-rows/op")
			b.ReportMetric(float64(proto.Size(out)), "output-bytes/op")
		})
	}
}

// Each new row displaces a previous winner. Only the last K survive this leaf.
func BenchmarkDescendingLogSelection(b *testing.B) {
	rows := logFixture(10000, 0)
	for i, row := range rows.GetRecords() {
		row.Start = timestamppb.New(time.Unix(int64(-i), 0))
	}

	options := &qdata.LogOptions{Limit: 100, Direction: "forward"}

	b.ReportAllocs()

	for b.Loop() {
		selection := new(logSelection)
		selection.options = options

		err := selection.add(b.Context(), rows)
		if err != nil {
			b.Fatal(err)
		}

		if len(selection.finish().GetRecords()) != 100 {
			b.Fatal("unexpected log count")
		}
	}
}

func TestLogSelectionOwnership(t *testing.T) {
	t.Parallel()

	options := &qdata.LogOptions{Limit: 2, Direction: "forward"}
	merger := newMerger(qdata.SignalLogs, nil, options)
	part := logFixture(20, 0)
	require.NoError(t, merger.logs.add(t.Context(), part))

	for _, row := range part.GetRecords() {
		row.Start.Seconds = 500
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	result, err := merger.finish(ctx)
	require.Nil(t, result)
	require.Equal(t, qerror.CodeCanceled, qerror.CodeOf(err))

	result, err = merger.finish(t.Context())
	require.NoError(t, err)
	require.Len(t, result.GetLogs().GetRecords(), 2)

	for _, row := range result.GetLogs().GetRecords() {
		require.Zero(t, row.GetStart().GetSeconds())
	}
}
