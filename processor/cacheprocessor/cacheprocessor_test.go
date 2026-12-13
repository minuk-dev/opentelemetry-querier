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
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCachePartitionsVerifiedIdentity(t *testing.T) {
	t.Parallel()

	cache, err := cacheprocessor.New(cacheprocessor.Config{
		TTL: time.Minute, MaxEntryBytes: 0, MaxBytes: 1024, RequireVerifiedIdentity: true, Key: "",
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
			TTL: time.Second, MaxEntryBytes: 0, MaxBytes: 2048, Key: "", RequireVerifiedIdentity: false,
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

func TestEntryBudget(t *testing.T) {
	t.Parallel()

	var cfg cacheprocessor.Config

	cfg.TTL = time.Hour
	cfg.MaxBytes = 4096
	cfg.MaxEntryBytes = -1
	_, err := cacheprocessor.New(cfg)
	require.Error(t, err)

	cfg.MaxEntryBytes = 32
	cache, err := cacheprocessor.New(cfg)
	require.NoError(t, err)

	query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)),
		Range: &qdata.TimeRange{End: timestamppb.Now()}}

	var calls atomic.Int32

	next := func(_ context.Context, child *qdata.Query) (*qdata.Result, error) {
		calls.Add(1)

		result := &qdata.Result{Signal: qdata.SignalMetrics}
		if qdata.TenantID(child) == "large" {
			qdata.Warn(result, "large", "large response that exceeds the single entry limit", "test")
		}

		qdata.SetTenantID(child, "changed")

		return result, nil
	}

	respond := func(result *qdata.Result) (*qdata.Result, error) { return result, nil }

	for _, tenant := range []string{"small", "large", "large", "small"} {
		qdata.SetTenantID(query, tenant)
		_, err = cache.ProcessDispatch(t.Context(), query, next, respond)
		require.NoError(t, err)
		require.Equal(t, tenant, qdata.TenantID(query))
	}

	require.EqualValues(t, 3, calls.Load())
}

func TestCustomKeyPreservesIdentityPartitions(t *testing.T) {
	t.Parallel()

	var cfg cacheprocessor.Config

	cfg.TTL, cfg.MaxBytes, cfg.Key, cfg.RequireVerifiedIdentity = time.Hour, 4096, "common", true
	cache, err := cacheprocessor.New(cfg)
	require.NoError(t, err)

	query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)),
		Range: &qdata.TimeRange{End: timestamppb.Now()}}
	qdata.SetTenantID(query, "team")

	var calls atomic.Int32

	next := countingBackend(&calls)
	respond := func(result *qdata.Result) (*qdata.Result, error) { return verifyCacheFeedback(t, result) }

	var identity qdata.Identity

	identity.Authority, identity.Principal, identity.Tenant = "idp", "alice", "team"
	identity.Groups = []string{"blue", "audit"}
	identity.Roles, identity.Scopes = []string{"read", "write"}, []string{"metrics", "logs"}
	check := func(id qdata.Identity, want int32) {
		ctx := qdata.WithIdentity(t.Context(), id)
		_, err := cache.ProcessDispatch(ctx, query, next, respond)
		require.NoError(t, err)
		require.Equal(t, want, calls.Load())
	}
	check(identity, 1)
	identity.Groups = []string{"audit", "blue", "blue"}
	identity.Roles, identity.Scopes = []string{"write", "read", "read"}, []string{"logs", "metrics"}
	check(identity, 1)

	variants := []func(*qdata.Identity){
		func(id *qdata.Identity) { id.Authority = "another" },
		func(id *qdata.Identity) { id.Principal = "bob" },
		func(id *qdata.Identity) { id.Roles = []string{"read"} },
		func(id *qdata.Identity) { id.Scopes = []string{"logs"} },
		func(id *qdata.Identity) { id.Groups = []string{"blue"} },
	}
	unique := int32(1)

	for _, change := range variants {
		variant := identity
		change(&variant)

		unique++
		check(variant, unique)
	}

	check(identity, unique)
	identity.Tenant = "different"
	// Tenant mismatch must bypass both lookup and publication.
	check(identity, unique+1)
	check(identity, unique+2)
	qdata.SetTenantID(query, identity.Tenant)
	check(identity, unique+3)
	check(identity, unique+3)
}

func verifyCacheFeedback(t *testing.T, result *qdata.Result) (*qdata.Result, error) {
	t.Helper()
	require.Len(t, result.GetFeedback().GetNotifications(), 1)

	err := t.Context().Err()
	if err != nil {
		return nil, fmt.Errorf("response interrupted: %w", err)
	}

	result.Feedback = nil

	return result, nil
}

func countingBackend(calls *atomic.Int32) processor.DispatchFunc {
	return func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("dispatch interrupted: %w", ctx.Err())
		}

		calls.Add(1)

		result := &qdata.Result{Signal: qdata.SignalMetrics}
		qdata.Warn(result, "fresh", "upstream", "test")

		return result, nil
	}
}

func TestShutdownDrainsDispatch(t *testing.T) {
	t.Parallel()

	for name, leave := range map[string]bool{"two waiters": false, "last waiter departed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { verifyDrain(t, leave) })
		})
	}
}

func verifyDrain(t *testing.T, leave bool) {
	t.Helper()

	cache, query := shutdownFixture(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	release := make(chan struct{})

	var calls, canceled atomic.Int32

	next := func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
		calls.Add(1)
		<-ctx.Done()
		canceled.Add(1)
		<-release

		if leave {
			return vector(1), nil
		}

		return nil, fmt.Errorf("downstream cleanup: %w", ctx.Err())
	}
	respond := func(result *qdata.Result) (*qdata.Result, error) { return result, nil }
	finished := make(chan error, 2)

	for range 2 {
		go func() {
			_, dispatchErr := cache.ProcessDispatch(ctx, query, next, respond)
			finished <- dispatchErr
		}()
	}

	synctest.Wait()

	if leave {
		cancel()
		synctest.Wait()
	}

	deadline, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()

	err := cache.Shutdown(deadline)

	// Observe both waiters and the worker before test cleanup can release them.
	synctest.Wait()

	canceledBeforeCleanup, returned := canceled.Load(), len(finished)

	cancel()
	close(release)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 1, canceledBeforeCleanup)
	require.Equal(t, 2, returned)

	checkWaiterErrors(t, finished, leave)
	require.NoError(t, cache.Shutdown(t.Context()))
	_, err = cache.ProcessDispatch(t.Context(), query, next, respond)
	require.Error(t, err)
	require.EqualValues(t, 1, calls.Load())
}

func checkWaiterErrors(t *testing.T, finished <-chan error, leave bool) {
	t.Helper()

	for range 2 {
		result := <-finished
		require.Error(t, result)

		if !leave {
			require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(result))
		}
	}
}

func TestShutdownBeforeFirstQuery(t *testing.T) {
	t.Parallel()

	cache, _ := shutdownFixture(t)
	require.NoError(t, cache.Shutdown(t.Context()))
	require.NoError(t, cache.Shutdown(t.Context()))
	_, err := cache.ProcessDispatch(t.Context(), nil, nil, nil)
	require.Error(t, err)
}

func shutdownFixture(t *testing.T) (*cacheprocessor.Processor, *qdata.Query) {
	t.Helper()

	var cfg cacheprocessor.Config

	cfg.TTL = time.Hour
	cfg.MaxBytes = 4096
	cache, err := cacheprocessor.New(cfg)
	require.NoError(t, err)

	query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)),
		Range: &qdata.TimeRange{End: timestamppb.Now()}}
	qdata.SetTenantID(query, "tenant")

	return cache, query
}

func TestShutdownDuringResponse(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cache, query := shutdownFixture(t)
		responding := make(chan struct{})
		release := make(chan struct{})
		finished := make(chan error, 1)

		go func() {
			_, err := cache.ProcessDispatch(t.Context(), query, func(context.Context, *qdata.Query) (*qdata.Result, error) {
				return vector(1), nil
			}, func(result *qdata.Result) (*qdata.Result, error) {
				close(responding)
				<-release

				return result, nil
			})
			finished <- err
		}()

		<-responding

		err := cache.Shutdown(t.Context())

		close(release)
		require.NoError(t, err)
		require.NoError(t, <-finished)
		_, err = cache.ProcessDispatch(t.Context(), query, nil, nil)
		require.Error(t, err)
	})
}
