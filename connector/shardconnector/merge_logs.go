package shardconnector

import (
	"cmp"
	"container/heap"
	"context"
	"math"
	"slices"

	"github.com/minuk-dev/opentelemetry-querier/qerror"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"google.golang.org/protobuf/proto"
)

type logCandidate struct {
	record  *qdata.LogRecord
	ordinal int
}

// Responses arrive here in target order. An ordinal breaks timestamp ties
// by target and original row order even when the input streams are unsorted.
type logSelection struct {
	options    *qdata.LogOptions
	logs       qdata.Logs
	incomplete bool
	seen       int
	best       []logCandidate
}

func (s *logSelection) Len() int           { return len(s.best) }
func (s *logSelection) Less(i, j int) bool { return s.rank(s.best[i], s.best[j]) > 0 }
func (s *logSelection) Swap(i, j int)      { s.best[i], s.best[j] = s.best[j], s.best[i] }
func (s *logSelection) Push(v any)         { item, _ := v.(logCandidate); s.best = append(s.best, item) }
func (s *logSelection) Pop() any {
	last := s.Len() - 1
	item := s.best[last]
	clear(s.best[last:])
	s.best = s.best[:last]

	return item
}

func (s *logSelection) add(ctx context.Context, part *qdata.Logs) error {
	if part.GetSearchMetadata() == nil {
		s.incomplete = true
		s.logs.SearchMetadata = nil
	} else if !s.incomplete {
		err := mergeSearchMetadata(&s.logs, part.GetSearchMetadata())
		if err != nil {
			return err
		}
	}

	if s.options.GetLimit() <= 0 {
		s.logs.Records = append(s.logs.Records, part.GetRecords()...)

		return nil
	}

	// For a large leaf, borrow its rows until selection is complete. Cloning
	// every transient winner would copy the entire leaf in reverse order.
	// Small leaves clone on admission to avoid scanning K slots per tiny leaf.
	start := s.seen
	batch := int64(len(part.GetRecords())) >= s.options.GetLimit()

	for _, row := range part.GetRecords() {
		if ctx.Err() != nil {
			return qerror.UpstreamTransportError(ctx.Err())
		}

		s.offer(logCandidate{record: row, ordinal: s.seen}, batch)
		s.seen++
	}

	if batch {
		return s.detach(ctx, start)
	}

	return nil
}

func (s *logSelection) detach(ctx context.Context, start int) error {
	for index, item := range s.best {
		if item.ordinal < start {
			continue
		}

		if ctx.Err() != nil {
			return qerror.UpstreamTransportError(ctx.Err())
		}

		s.best[index].record = proto.CloneOf(item.record)
	}

	return nil
}

func (s *logSelection) compare(a, b *qdata.LogRecord) int {
	order := a.GetStart().AsTime().Compare(b.GetStart().AsTime())
	if s.options.GetDirection() == "forward" {
		return order
	}

	return -order
}

func (s *logSelection) rank(a, b logCandidate) int {
	if order := s.compare(a.record, b.record); order != 0 {
		return order
	}

	return cmp.Compare(a.ordinal, b.ordinal)
}

// Keep the worst candidate at the root. Detach admitted rows from any
// shared backing arrays in the backend response before releasing it.
func (s *logSelection) offer(item logCandidate, borrow bool) {
	full := int64(len(s.best)) == s.options.GetLimit()
	if full && s.rank(item, s.best[0]) >= 0 {
		return
	}

	if !borrow {
		item.record = proto.CloneOf(item.record)
	}

	if full {
		s.best[0] = item
		heap.Fix(s, 0)
	} else {
		heap.Push(s, item)
	}
}

func (s *logSelection) finish() *qdata.Logs {
	if s.options.GetLimit() <= 0 {
		slices.SortStableFunc(s.logs.Records, s.compare)
	} else {
		slices.SortFunc(s.best, s.rank)

		s.logs.Records = make([]*qdata.LogRecord, len(s.best))
		for index, item := range s.best {
			s.logs.Records[index] = item.record
		}

		s.best = nil
	}

	return &s.logs
}

func mergeSearchMetadata(logs *qdata.Logs, part *pb.SearchMetadata) error {
	if logs.SearchMetadata == nil {
		logs.SearchMetadata = proto.CloneOf(part)

		return nil
	}

	meta := logs.SearchMetadata
	if meta.GetTotal() == nil || part.GetTotal() == nil || meta.GetTotal().Value == nil || part.GetTotal().Value == nil {
		meta.Total = nil
	} else {
		if !addCount(meta.GetTotal().Value, part.GetTotal().GetValue()) {
			return invalidResult()
		}

		if part.GetTotal().GetRelation() != "eq" {
			meta.Total.Relation = "gte"
		}
	}

	return mergeShardCounts(meta, part)
}

func mergeShardCounts(meta, part *pb.SearchMetadata) error {
	if meta.GetShards() == nil || part.GetShards() == nil {
		meta.Shards = nil

		return nil
	}

	if !addCount(&meta.Shards.Total, part.GetShards().GetTotal()) ||
		!addCount(&meta.Shards.Successful, part.GetShards().GetSuccessful()) ||
		!addCount(&meta.Shards.Skipped, part.GetShards().GetSkipped()) {
		return invalidResult()
	}

	return nil
}

func addCount(sum *int64, delta int64) bool {
	if delta < 0 || *sum > math.MaxInt64-delta {
		return false
	}

	*sum += delta

	return true
}

func invalidSearchMetadata(meta *pb.SearchMetadata) bool {
	shards := meta.GetShards()

	return meta.GetTimedOut() || meta.GetTotal().GetValue() < 0 || shards.GetFailed() != 0 ||
		shards.GetTotal() < 0 || shards.GetSuccessful() < 0 || shards.GetSkipped() < 0
}
