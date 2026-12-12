package shardconnector

import (
	"slices"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"google.golang.org/protobuf/proto"
)

func mergeLogs(parts []*qdata.Result, options *qdata.LogOptions) *qdata.Logs {
	logs := new(qdata.Logs)
	completeMetadata := true

	for _, part := range parts {
		meta := part.GetLogs().GetSearchMetadata()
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
		clear(logs.Records[limit:])
		logs.Records = logs.Records[:limit]
	}

	return logs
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
