package shardconnector_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/minuk-dev/opentelemetry-querier/connector/shardconnector"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestOrderedReductionWindow(t *testing.T) {
	t.Parallel()

	for _, stop := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			cfg := config(t)
			cfg.Parallelism = 2

			var calls atomic.Int32

			release := make(chan struct{})

			targets := windowTargets(&calls, release)
			executor := build(t, shardconnector.NewFactory(), cfg, targets)
			query := selectQuery(nil)
			query.Plan = qdata.Plan(qdata.AggregateNode(qdata.AggSum, nil, nil, 0, query.GetPlan().GetRoot()))

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var (
				result *qdata.Result
				err    error
			)

			done := make(chan struct{})

			go func() {
				defer close(done)

				result, err = executor.Dispatch(ctx, query)
			}()

			synctest.Wait()
			require.EqualValues(t, 2, calls.Load(), "blocked first target must bound the reorder window")

			if stop {
				cancel()
				<-done
				require.Nil(t, result)
				require.Equal(t, qerror.CodeCanceled, qerror.CodeOf(err))

				return
			}

			close(release)
			<-done
			require.NoError(t, err)
			require.EqualValues(t, 4, calls.Load())
			require.InDelta(t, 12, result.GetMetrics().GetSeries()[0].GetPoints()[0].GetValue().GetDoubleValue(), 1e-9)

			var sources []string
			for _, note := range result.GetFeedback().GetNotifications() {
				sources = append(sources, note.GetSource())
			}

			require.Equal(t, []string{east, west, "metrics/x", "metrics/y"}, sources)
		})
	}
}

func windowTargets(calls *atomic.Int32, release <-chan struct{}) map[string]pipeline.Handler {
	targets := make(map[string]pipeline.Handler)
	for _, name := range []string{east, west, "metrics/x", "metrics/y"} {
		targets[name] = pipeline.HandlerFunc(func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
			calls.Add(1)

			if name == east {
				select {
				case <-release:
				case <-ctx.Done():
					return nil, context.Canceled
				}
			}

			result := metrics(series("shared", name, 3))
			qdata.Warn(result, "source", name, name)

			return result, nil
		})
	}

	return targets
}
