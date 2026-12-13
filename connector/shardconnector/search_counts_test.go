package shardconnector_test

import (
	"math"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/connector/shardconnector"
	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func countedLogs(second int64) *qdata.Result {
	stamp := timestamppb.New(time.Unix(second, 0))
	logs := &qdata.Logs{
		Records: []*qdata.LogRecord{{Start: stamp, End: stamp}},
		SearchMetadata: &pb.SearchMetadata{Total: &pb.SearchTotal{Value: new(int64(0)), Relation: "eq"},
			Shards: &pb.SearchShards{}},
	}

	return &qdata.Result{Signal: qdata.SignalLogs, Data: &pb.Result_Logs{Logs: logs}}
}

func TestSearchCounts(t *testing.T) {
	t.Parallel()

	for name, counter := range map[string]func(*pb.SearchMetadata) *int64{
		"hits":       func(meta *pb.SearchMetadata) *int64 { return meta.GetTotal().Value },
		"total":      func(meta *pb.SearchMetadata) *int64 { return &meta.Shards.Total },
		"successful": func(meta *pb.SearchMetadata) *int64 { return &meta.Shards.Successful },
		"skipped":    func(meta *pb.SearchMetadata) *int64 { return &meta.Shards.Skipped },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for _, limit := range []int64{0, 1} {
				for _, extra := range []int64{1, 2, -1} {
					cfg := config(t)
					cfg.Strategy.Routes = map[string]string{"seoul": "logs/a", "busan": "logs/b"}
					first, last := countedLogs(1), countedLogs(2)
					*counter(first.GetLogs().GetSearchMetadata()) = math.MaxInt64 - 1
					*counter(last.GetLogs().GetSearchMetadata()) = extra
					last.GetLogs().GetSearchMetadata().Total.Relation = "gte"
					worker := build(t, shardconnector.NewFactory(), cfg, map[string]pipeline.Handler{
						"logs/a": respond(first), "logs/b": respond(last),
					})
					query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalLogs, nil)),
						LogOptions: &qdata.LogOptions{Direction: "forward", Limit: limit}}

					result, err := worker.Dispatch(t.Context(), query)
					if extra != 1 {
						require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
						require.Nil(t, result)

						continue
					}

					require.NoError(t, err)
					require.Equal(t, int64(math.MaxInt64), *counter(result.GetLogs().GetSearchMetadata()))
					require.Equal(t, "gte", result.GetLogs().GetSearchMetadata().GetTotal().GetRelation())
					require.Equal(t, int64(1), result.GetLogs().GetRecords()[0].GetStart().GetSeconds())
				}
			}
		})
	}
}
