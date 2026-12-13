package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

// WithBackendRetry wraps a read dispatcher while preserving lifecycle calls.
func WithBackendRetry(next dispatcher.Dispatcher, cfg RetryConfig, logger *slog.Logger) dispatcher.Dispatcher {
	if cfg.MaxAttempts <= 1 {
		return next
	}

	return retryDispatcher{Dispatcher: next, cfg: cfg, logger: logger}
}

type retryDispatcher struct {
	dispatcher.Dispatcher

	cfg    RetryConfig
	logger *slog.Logger
}

func (d retryDispatcher) Dispatch(ctx context.Context, query *qdata.Query) (*qdata.Result, error) {
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return nil, queryContextError(ctx)
		}

		result, err := checkedResult(d.Dispatcher.Dispatch(ctx, query))
		if ctx.Err() != nil {
			return nil, queryContextError(ctx)
		}

		if !d.canRetry(query, attempt, err) {
			if attempt > 1 {
				d.logger.DebugContext(ctx, "backend retry finished", "attempts", attempt, "success", err == nil)
			}

			if err != nil {
				return result, fmt.Errorf("backend attempt %d: %w", attempt, err)
			}

			return result, nil
		}

		d.logger.DebugContext(ctx, "backend retry scheduled", "attempt", attempt+1)

		timer := time.NewTimer(d.cfg.Backoff)
		select {
		case <-ctx.Done():
			timer.Stop()

			return nil, queryContextError(ctx)
		case <-timer.C:
		}
	}
}

func (d retryDispatcher) canRetry(query *qdata.Query, attempt int, err error) bool {
	return query.GetContext() != qdata.ContextStreaming && attempt < d.cfg.MaxAttempts && qerror.RetryableRead(err)
}
