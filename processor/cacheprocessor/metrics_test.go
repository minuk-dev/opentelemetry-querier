package cacheprocessor_test

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/processor/cacheprocessor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func vector(count int) *qdata.Result {
	stamp := timestamppb.New(time.Unix(1700000000, 250000000))

	data := new(qdata.Metrics)
	for index := range count {
		data.Series = append(data.Series, &qdata.MetricSeries{Name: "up",
			Attributes: qdata.NewAttrs("job", qdata.Str(strconv.Itoa(index)), "cluster", qdata.Str("a")),
			Points:     []*qdata.MetricPoint{{Start: stamp, End: stamp, Value: qdata.Double(float64(index))}}})
	}

	return &qdata.Result{Signal: qdata.SignalMetrics, Data: &pb.Result_Metrics{Metrics: data}}
}

func warmCache(tb testing.TB, data *qdata.Result) func() (*qdata.Result, error) {
	tb.Helper()

	var cfg cacheprocessor.Config

	cfg.TTL = time.Hour
	cfg.MaxBytes = 64 << 20
	cache, err := cacheprocessor.New(cfg)
	require.NoError(tb, err)

	query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)),
		Range: &qdata.TimeRange{End: timestamppb.Now()}}
	qdata.SetTenantID(query, "tenant")

	var calls atomic.Int32

	next := func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("cache benchmark: %w", ctx.Err())
		}

		calls.Add(1)

		return data, nil
	}
	respond := func(result *qdata.Result) (*qdata.Result, error) { return result, nil }
	ctx := tb.Context()
	get := func() (*qdata.Result, error) { return cache.ProcessDispatch(ctx, query, next, respond) }
	_, err = get()
	require.NoError(tb, err)
	tb.Cleanup(func() { require.EqualValues(tb, 1, calls.Load()) })

	return get
}

func TestConcurrentVectorHits(t *testing.T) {
	t.Parallel()

	expected := vector(100)

	get := warmCache(t, expected)
	for index := range 8 {
		t.Run(strconv.Itoa(index), func(t *testing.T) {
			t.Parallel()

			result, err := get()
			require.NoError(t, err)
			require.True(t, proto.Equal(expected, result))
			rows := result.GetMetrics().GetSeries()
			first := rows[0]
			point := first.GetPoints()[0]
			point.Start.Seconds = 0
			require.NotZero(t, point.GetEnd().GetSeconds())
			point.Value = qdata.Double(-1)

			qdata.AttrPutString(first.GetAttributes(), "job", "changed")
			qdata.AttrPutString(first.GetAttributes(), "other", "added")
			first.Points = append(first.Points, point)

			require.True(t, proto.Equal(rows[1], expected.GetMetrics().GetSeries()[1]))
		})
	}
}

func TestVectorFallback(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*qdata.Result){
		"feedback": func(result *qdata.Result) { qdata.Warn(result, "test", "sample warning", "test") },
		"unknown": func(result *qdata.Result) {
			result.GetMetrics().GetSeries()[0].ProtoReflect().SetUnknown([]byte{0x78, 1})
		},
		"range": func(result *qdata.Result) {
			series := result.GetMetrics().GetSeries()[0]
			series.Points = append(series.Points, series.GetPoints()[0])
		},
		"typed label": func(result *qdata.Result) {
			qdata.AttrPut(result.GetMetrics().GetSeries()[0].GetAttributes(), "job", qdata.Double(3))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			data := vector(100)
			change(data)
			get := warmCache(t, data)
			result, err := get()
			require.NoError(t, err)
			require.True(t, proto.Equal(data, result))
		})
	}
}

func BenchmarkVectorHit(b *testing.B) {
	for _, size := range []int{100, 10000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			get := warmCache(b, vector(size))
			b.ReportAllocs()

			for b.Loop() {
				_, err := get()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSharedVectorMissIsolation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var cfg cacheprocessor.Config

		cfg.TTL, cfg.MaxBytes = time.Minute, 1<<20
		cache, err := cacheprocessor.New(cfg)
		require.NoError(t, err)

		query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)),
			Range: &qdata.TimeRange{End: timestamppb.Now()}}
		qdata.SetTenantID(query, "tenant")

		source := vector(100)
		release := make(chan struct{})

		var calls atomic.Int32

		next := func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("dispatch interrupted: %w", ctx.Err())
			}

			calls.Add(1)
			<-release

			return source, nil
		}
		respond := func(result *qdata.Result) (*qdata.Result, error) { return result, nil }
		results := make(chan *qdata.Result, 2)

		for range 2 {
			go func() {
				result, err := cache.ProcessDispatch(t.Context(), query, next, respond)
				if err != nil {
					t.Error(err)
				}

				results <- result
			}()
		}

		synctest.Wait()
		close(release)

		first, second := <-results, <-results
		require.True(t, proto.Equal(first, source))
		first.GetMetrics().GetSeries()[0].Points[0].End.Seconds = 0

		require.True(t, proto.Equal(second, vector(100)))
		hit, err := cache.ProcessDispatch(t.Context(), query, next, respond)
		require.NoError(t, err)
		require.True(t, proto.Equal(hit, vector(100)))
		require.EqualValues(t, 1, calls.Load())
	})
}

func BenchmarkVectorMiss(b *testing.B) {
	var cfg cacheprocessor.Config

	cfg.TTL, cfg.MaxBytes = time.Hour, 64<<20
	cache, err := cacheprocessor.New(cfg)
	require.NoError(b, err)

	data := vector(10000)
	query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)),
		Range: &qdata.TimeRange{End: timestamppb.Now()}}
	qdata.SetTenantID(query, "team")

	next := func(context.Context, *qdata.Query) (*qdata.Result, error) { return data, nil }
	respond := func(result *qdata.Result) (*qdata.Result, error) { return result, nil }

	b.ReportAllocs()

	for b.Loop() {
		query.Range.End.Seconds++

		_, err := cache.ProcessDispatch(b.Context(), query, next, respond)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestInvalidVectorBypassesCache(t *testing.T) {
	t.Parallel()

	var cfg cacheprocessor.Config

	cfg.TTL, cfg.MaxBytes = time.Hour, 1<<20
	cache, err := cacheprocessor.New(cfg)
	require.NoError(t, err)

	data := vector(100)
	data.GetMetrics().GetSeries()[0].Name = string([]byte{0xff})
	query := &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil)),
		Range: &qdata.TimeRange{End: timestamppb.Now()}}
	qdata.SetTenantID(query, "team")

	var calls atomic.Int32

	next := func(context.Context, *qdata.Query) (*qdata.Result, error) {
		calls.Add(1)

		return data, nil
	}

	respond := func(result *qdata.Result) (*qdata.Result, error) { return result, nil }
	for range 2 {
		_, err = cache.ProcessDispatch(t.Context(), query, next, respond)
		require.NoError(t, err)
	}

	require.EqualValues(t, 2, calls.Load())
}
