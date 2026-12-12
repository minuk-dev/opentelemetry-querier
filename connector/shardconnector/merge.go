package shardconnector

import (
	"context"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

type resultMerger struct {
	out    *qdata.Result
	logs   logSelection
	series []*qdata.MetricSeries
	first  *reduction
	outer  []*qdata.Aggregate
}

func newMerger(signal qdata.Signal, aggregates []*qdata.Aggregate, options *qdata.LogOptions) *resultMerger {
	merger := new(resultMerger)
	merger.logs.options = options

	merger.out = &qdata.Result{Signal: signal}
	if len(aggregates) > 0 {
		merger.first = newReduction(aggregates[0])
		merger.outer = aggregates[1:]
	}

	return merger
}

func (m *resultMerger) add(ctx context.Context, part *qdata.Result) error {
	for _, note := range part.GetFeedback().GetNotifications() {
		qdata.Notify(m.out, note.GetSeverity(), note.GetCode(), note.GetMessage(), note.GetSource())
	}

	if m.first != nil {
		return m.first.add(ctx, part.GetMetrics().GetSeries())
	}

	if m.out.GetSignal() == qdata.SignalLogs {
		return m.logs.add(ctx, part.GetLogs())
	}

	m.series = append(m.series, part.GetMetrics().GetSeries()...)

	return nil
}

func (m *resultMerger) finish(ctx context.Context) (*qdata.Result, error) {
	if m.out.GetSignal() == qdata.SignalLogs {
		if ctx.Err() != nil {
			return nil, qerror.UpstreamTransportError(ctx.Err())
		}

		m.out.Data = &pb.Result_Logs{Logs: m.logs.finish()}

		if ctx.Err() != nil {
			return nil, qerror.UpstreamTransportError(ctx.Err())
		}

		return m.out, nil
	}

	if m.first != nil {
		series, err := m.first.finish(ctx)
		if err != nil {
			return nil, err
		}

		m.series = series
		m.first = nil
	}

	for _, agg := range m.outer {
		next := newReduction(agg)

		err := next.add(ctx, m.series)
		if err != nil {
			return nil, err
		}

		m.series, err = next.finish(ctx)
		if err != nil {
			return nil, err
		}
	}

	m.out.Data = &pb.Result_Metrics{Metrics: &qdata.Metrics{Series: m.series}}

	return m.out, nil
}

func invalidResult() error {
	return qerror.New(qerror.CodeUnavailable, "shard: incomplete or incompatible backend result")
}
