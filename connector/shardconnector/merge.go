package shardconnector

import (
	"context"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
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
		logs := mergeLogs(parts, options)

		out.Data = &pb.Result_Logs{Logs: logs}

		return out, nil
	}

	metrics := new(qdata.Metrics)

	for _, part := range parts {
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
