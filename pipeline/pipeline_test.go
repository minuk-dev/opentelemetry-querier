package pipeline_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

// recordingProc records the order in which its hooks run.
type recordingProc struct {
	processor.Base

	name  string
	trace *[]string
}

func (p *recordingProc) ProcessQuery(_ context.Context, _ *qdata.Query) error {
	*p.trace = append(*p.trace, "query:"+p.name)

	return nil
}

func (p *recordingProc) ProcessResult(_ context.Context, _ *qdata.Query, _ *qdata.Result) error {
	*p.trace = append(*p.trace, "result:"+p.name)

	return nil
}

type stubDispatcher struct {
	dispatcher.Base

	result *qdata.Result
}

func (d *stubDispatcher) Dispatch(_ context.Context, _ *qdata.Query) (*qdata.Result, error) {
	return d.result, nil
}

func TestMissingBackendResult(t *testing.T) {
	t.Parallel()

	pipe := pipeline.New("metrics", nil, new(stubDispatcher))
	result, err := pipe.Handle(t.Context(), new(qdata.Query))
	require.Nil(t, result)
	require.EqualError(t, err, `pipeline "metrics": missing dispatcher result`)
	require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
}

func TestHandleRunsRequestForwardAndResultReverse(t *testing.T) {
	t.Parallel()

	var trace []string

	procA := &recordingProc{Base: processor.Base{}, name: "a", trace: &trace}
	procB := &recordingProc{Base: processor.Base{}, name: "b", trace: &trace}
	pipe := pipeline.New("test",
		[]processor.Processor{procA, procB},
		&stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}},
	)

	_, err := pipe.Handle(context.Background(), &qdata.Query{})
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}

	want := []string{"query:a", "query:b", "result:b", "result:a"}
	if len(trace) != len(want) {
		t.Fatalf("trace = %v, want %v", trace, want)
	}

	for i := range want {
		if trace[i] != want[i] {
			t.Fatalf("trace = %v, want %v", trace, want)
		}
	}
}

func TestHandleDefaultsResultSignalFromQuery(t *testing.T) {
	t.Parallel()

	pipe := pipeline.New("test", nil, &stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}})

	result, err := pipe.Handle(context.Background(), &qdata.Query{Signal: qdata.SignalMetrics})
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}

	if result.GetSignal() != qdata.SignalMetrics {
		t.Fatalf("signal = %v, want metrics", result.GetSignal())
	}
}

func TestHandlePopulatesQuerySignalsFromPlan(t *testing.T) {
	t.Parallel()

	// A cross-signal plan (metrics + logs); Handle mirrors its signal set onto
	// Query.signals before any processor runs.
	plan := qdata.Plan(qdata.BinaryNode(qdata.BinAnd,
		qdata.SelectNode(qdata.SignalMetrics, nil),
		qdata.SelectNode(qdata.SignalLogs, nil), nil))
	query := &qdata.Query{Plan: plan}

	pipe := pipeline.New("test", nil, &stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}})

	_, err := pipe.Handle(context.Background(), query)
	require.NoError(t, err)
	assert.Equal(t, []qdata.Signal{qdata.SignalMetrics, qdata.SignalLogs}, query.GetSignals())
}

func TestHandleLeavesSignalsEmptyWithoutPlan(t *testing.T) {
	t.Parallel()

	query := &qdata.Query{Signal: qdata.SignalMetrics}

	pipe := pipeline.New("test", nil, &stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}})

	_, err := pipe.Handle(context.Background(), query)
	require.NoError(t, err)
	assert.Empty(t, query.GetSignals(), "no plan means no signal set to mirror")
}

// TestHandleRejectsMalformedPlan is the regression test for issue #67: the
// pipeline is the one place every acceptor funnels through, so it runs
// qdata.ValidatePlan on the client's plan and rejects a malformed one as
// CodeInvalidArgument before any processor or dispatcher sees it. Without it a
// zero time_agg window surfaced as an upstream failure, an aggregate setting
// both by and without silently lost its without, and an empty function name
// rendered as "(...)".
func TestHandleRejectsMalformedPlan(t *testing.T) {
	t.Parallel()

	metrics := qdata.SelectNode(qdata.SignalMetrics, nil)

	cases := []struct {
		name string
		plan *qdata.QueryPlan
	}{
		{
			name: "time_agg zero window",
			plan: qdata.Plan(qdata.TimeAggNode(qdata.TimeAggRate, 0, metrics)),
		},
		{
			name: "aggregate by and without",
			plan: qdata.Plan(qdata.AggregateNode(qdata.AggSum, []string{"job"}, []string{"instance"}, 0, metrics)),
		},
		{
			name: "function empty name",
			plan: qdata.Plan(qdata.FunctionNode("", []*qdata.Node{metrics})),
		},
		{
			name: "empty node",
			plan: qdata.Plan(&qdata.Node{}),
		},
		{
			name: "nil root",
			plan: qdata.Plan(nil),
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			var trace []string

			proc := &recordingProc{Base: processor.Base{}, name: "a", trace: &trace}
			pipe := pipeline.New("test",
				[]processor.Processor{proc},
				&stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}},
			)

			_, err := pipe.Handle(context.Background(), &qdata.Query{Plan: testCase.plan})
			require.Error(t, err)
			assert.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
			assert.Empty(t, trace, "a malformed plan must not reach the processors or the dispatcher")
		})
	}
}

// TestHandleAcceptsWellFormedPlan pins the other side of the check: a plan that
// ValidatePlan accepts still runs the full chain.
func TestHandleAcceptsWellFormedPlan(t *testing.T) {
	t.Parallel()

	var trace []string

	proc := &recordingProc{Base: processor.Base{}, name: "a", trace: &trace}
	plan := qdata.Plan(qdata.AggregateNode(qdata.AggSum, []string{"job"}, nil, 0,
		qdata.TimeAggNode(qdata.TimeAggRate, time.Minute,
			qdata.SelectNode(qdata.SignalMetrics, nil))))
	pipe := pipeline.New("test",
		[]processor.Processor{proc},
		&stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}},
	)

	_, err := pipe.Handle(context.Background(), &qdata.Query{Plan: plan})
	require.NoError(t, err)
	assert.Equal(t, []string{"query:a", "result:a"}, trace)
}

func TestInvalidQueryTime(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name  string
		query *qdata.Query
	}{
		{name: "unknown context", query: &qdata.Query{Context: -1}},
		{name: "missing bounds", query: &qdata.Query{Context: qdata.ContextRange}},
		{name: "invalid timestamp",
			query: &qdata.Query{Range: &qdata.TimeRange{End: &timestamppb.Timestamp{Seconds: 0, Nanos: -1}}}},
		{name: "reversed", query: &qdata.Query{Range: &qdata.TimeRange{
			Start: timestamppb.New(time.Unix(2, 0)), End: timestamppb.New(time.Unix(1, 0)),
		}}},
		{name: "negative step", query: &qdata.Query{Step: durationpb.New(-time.Second)}},
		{name: "zero step", query: &qdata.Query{Step: durationpb.New(0)}},
		{name: "overflow step", query: &qdata.Query{Step: &durationpb.Duration{Seconds: 315576000000, Nanos: 0}}},
		{name: "missing metric step", query: &qdata.Query{Signal: qdata.SignalMetrics, Context: qdata.ContextRange,
			Range: &qdata.TimeRange{Start: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(1, 0))}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			pipe := pipeline.New("test", nil, &stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}})
			_, err := pipe.Handle(t.Context(), test.query)
			require.Error(t, err)
			assert.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
		})
	}
}

type constraintProc struct {
	processor.Base
}

func (constraintProc) ProcessQuery(_ context.Context, query *qdata.Query) error {
	query.EnforcedMatchers = append(query.EnforcedMatchers,
		&qdata.LabelMatcher{Name: "tenant_id", Op: qdata.MatchEqual, Value: "acme"})

	return nil
}

func TestHandleRejectsUnappliedConstraints(t *testing.T) {
	t.Parallel()

	pipe := pipeline.New("metrics", []processor.Processor{constraintProc{Base: processor.Base{}}}, nil)
	_, err := pipe.Handle(t.Context(), &qdata.Query{})
	require.ErrorContains(t, err, "unapplied security constraints")
	assert.Equal(t, qerror.CodeInternal, qerror.CodeOf(err))

	pipe.Processors = nil
	_, err = pipe.Handle(t.Context(), &qdata.Query{
		EnforcedPredicates: []*qdata.Predicate{qdata.LeafPredicate(
			&qdata.LabelMatcher{Name: "tenant_id", Op: qdata.MatchEqual, Value: "acme"})},
	})
	require.ErrorContains(t, err, "unapplied security constraints")
}

type deadlineDispatcher struct {
	dispatcher.Base

	run func(context.Context) (*qdata.Result, error)
}

func (d deadlineDispatcher) Dispatch(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
	return d.run(ctx)
}

func TestHandleQueryDeadline(t *testing.T) {
	t.Parallel()
	t.Run("expired before dispatch", func(t *testing.T) {
		t.Parallel()

		pipe := pipeline.New("test", nil, deadlineDispatcher{
			Base: dispatcher.Base{},
			run: func(context.Context) (*qdata.Result, error) {
				t.Fatal("expired query reached backend")

				return nil, context.DeadlineExceeded
			},
		})
		pipe.Timeout = time.Hour

		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()

		_, err := pipe.Handle(ctx, &qdata.Query{})
		require.Equal(t, qerror.CodeDeadlineExceeded, qerror.CodeOf(err))
	})
	t.Run("backend observes expiration", func(t *testing.T) {
		t.Parallel()

		pipe := pipeline.New("test", nil, deadlineDispatcher{
			Base: dispatcher.Base{},
			run: func(ctx context.Context) (*qdata.Result, error) {
				<-ctx.Done()
				require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)

				return nil, ctx.Err()
			},
		})
		pipe.Timeout = 25 * time.Millisecond
		_, err := pipe.Handle(t.Context(), &qdata.Query{})
		require.Equal(t, qerror.CodeDeadlineExceeded, qerror.CodeOf(err))
	})
	t.Run("caller cancellation", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		pipe := pipeline.New("test", nil, deadlineDispatcher{
			Base: dispatcher.Base{},
			run: func(ctx context.Context) (*qdata.Result, error) {
				cancel()
				<-ctx.Done()

				return nil, ctx.Err()
			},
		})
		_, err := pipe.Handle(ctx, &qdata.Query{})
		require.Equal(t, qerror.CodeCanceled, qerror.CodeOf(err))
	})
}

func TestCancellationReleasesTenantAndBackendSlots(t *testing.T) {
	t.Parallel()

	limiter, err := pipeline.NewConcurrency(pipeline.ConcurrencyConfig{
		PerTenant: 1, Backends: map[string]int{"store": 1}, QueueSize: 0,
	})
	require.NoError(t, err)

	entered := make(chan struct{})

	var calls atomic.Int32

	backend := blockFirstDispatch(entered, &calls)
	pipe := pipeline.New("metrics", nil, limiter.WrapBackend("store", backend))
	pipe.Concurrency = limiter

	var identity qdata.Identity

	identity.Tenant = "first"
	tenant := qdata.WithIdentity(t.Context(), identity)

	active, cancel := context.WithCancel(tenant)
	defer cancel()

	done := make(chan error, 1)

	go func() {
		_, err := pipe.Handle(active, &qdata.Query{})
		done <- err
	}()

	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("backend was never reached: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("backend did not start")
	}

	_, err = pipe.Handle(tenant, &qdata.Query{})
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))

	identity.Tenant = "other"
	_, err = pipe.Handle(qdata.WithIdentity(t.Context(), identity), &qdata.Query{})
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))
	require.EqualValues(t, 1, calls.Load())

	cancel()
	require.Equal(t, qerror.CodeCanceled, qerror.CodeOf(<-done))

	_, err = pipe.Handle(tenant, &qdata.Query{})
	require.NoError(t, err)
	require.EqualValues(t, 2, calls.Load())
}

func blockFirstDispatch(entered chan<- struct{}, calls *atomic.Int32) deadlineDispatcher {
	return deadlineDispatcher{Base: dispatcher.Base{}, run: func(ctx context.Context) (*qdata.Result, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-ctx.Done()

			return nil, ctx.Err()
		}

		return &qdata.Result{}, nil
	}}
}

type offsetDispatcher struct{ *stubDispatcher }

func (offsetDispatcher) TimeCapabilities() qdata.TimeCapabilities {
	return qdata.TimeCapabilities{Offset: true, Lookback: false}
}

func TestBackendTimeCapabilities(t *testing.T) {
	t.Parallel()

	stub := &stubDispatcher{Base: dispatcher.Base{}, result: &qdata.Result{}}
	retry := pipeline.RetryConfig{MaxAttempts: 2, Backoff: time.Second}
	enabled := pipeline.WithBackendRetry(offsetDispatcher{stub}, retry, nil)
	pipe := pipeline.New("metrics/offset", nil, enabled)
	query := &qdata.Query{Modifier: &qdata.Modifier{Offset: durationpb.New(time.Minute)}}
	_, err := pipe.Handle(t.Context(), query)
	require.NoError(t, err)
	_, err = pipeline.New("metrics/plain", nil, stub).Handle(t.Context(), query)
	require.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))

	query.Modifier.Lookback = durationpb.New(time.Minute)
	_, err = pipe.Handle(t.Context(), query)
	require.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))

	query.Modifier = &qdata.Modifier{Offset: &durationpb.Duration{Seconds: 1, Nanos: -1}}
	_, err = pipe.Handle(t.Context(), query)
	require.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
}
