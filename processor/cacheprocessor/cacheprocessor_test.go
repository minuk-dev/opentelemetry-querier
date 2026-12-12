package cacheprocessor_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/minuk-dev/opentelemetry-querier/processor/cacheprocessor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCachePartitionsVerifiedIdentity(t *testing.T) {
	t.Parallel()

	cache, err := cacheprocessor.New(cacheprocessor.Config{
		TTL: time.Minute, MaxBytes: 1024, RequireVerifiedIdentity: true, Key: "",
	})
	require.NoError(t, err)
	require.Error(t, processor.ValidateOrder([]processor.Processor{cache, processor.Base{}}))

	query := &qdata.Query{
		Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)), Range: &qdata.TimeRange{End: timestamppb.Now()},
	}
	qdata.SetTenantID(query, "a")

	calls := 0
	next := func(context.Context, *qdata.Query) (*qdata.Result, error) {
		calls++

		return &qdata.Result{Signal: qdata.SignalMetrics}, nil
	}
	responses := 0

	respond := func(result *qdata.Result) (*qdata.Result, error) {
		responses++

		require.Equal(t, qdata.SignalMetrics, result.GetSignal())
		result.Signal = qdata.SignalLogs

		return result, nil
	}
	base := qdata.Identity{Authority: "idp", Principal: "alice", Tenant: "a", Groups: nil, Roles: nil, Scopes: nil}
	withGroups := func(groups ...string) context.Context {
		identity := base
		identity.Groups = groups

		return qdata.WithIdentity(t.Context(), identity)
	}

	for _, ctx := range []context.Context{
		t.Context(), t.Context(), withGroups("reader", "audit"), withGroups("audit", "reader"), withGroups("audit"),
	} {
		_, err := cache.ProcessDispatch(ctx, query, next, respond)
		require.NoError(t, err)
	}

	require.Equal(t, 4, calls)
	require.Equal(t, 5, responses)
}

func TestExpiredFlightDuringResponse(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cache, err := cacheprocessor.New(cacheprocessor.Config{
			TTL: time.Second, MaxBytes: 2048, Key: "", RequireVerifiedIdentity: false,
		})
		require.NoError(t, err)

		query := &qdata.Query{
			Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)), Range: &qdata.TimeRange{End: timestamppb.Now()},
		}
		qdata.SetTenantID(query, "tenant")

		var calls atomic.Int32

		next := func(context.Context, *qdata.Query) (*qdata.Result, error) {
			err := t.Context().Err()
			if err != nil {
				return nil, fmt.Errorf("dispatch canceled: %w", err)
			}

			if calls.Add(1) == 1 {
				return &qdata.Result{Signal: qdata.SignalMetrics}, nil
			}

			return &qdata.Result{Signal: qdata.SignalLogs}, nil
		}
		release := make(chan struct{})
		finished := make(chan error, 1)

		go func() {
			_, firstErr := cache.ProcessDispatch(t.Context(), query, next, func(result *qdata.Result) (*qdata.Result, error) {
				<-release

				return result, nil
			})
			finished <- firstErr
		}()

		synctest.Wait()
		time.Sleep(time.Second)

		respond := func(result *qdata.Result) (*qdata.Result, error) { return result, nil }
		fresh, err := cache.ProcessDispatch(t.Context(), query, next, respond)

		close(release)
		require.NoError(t, <-finished)
		require.NoError(t, err)
		require.Equal(t, qdata.SignalLogs, fresh.GetSignal())
		cached, err := cache.ProcessDispatch(t.Context(), query, next, respond)
		require.NoError(t, err)
		require.Equal(t, qdata.SignalLogs, cached.GetSignal())
		require.EqualValues(t, 2, calls.Load())
	})
}
