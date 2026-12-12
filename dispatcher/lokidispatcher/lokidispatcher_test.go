package lokidispatcher_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher/lokidispatcher"
	qdatav1 "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

func newServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(status)
		_, _ = writer.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	return server
}

func newDispatcher(endpoint string) *lokidispatcher.Dispatcher {
	return lokidispatcher.New(lokidispatcher.Config{
		MaxResponseBytes: 0, MaxSeries: 0, MaxSamples: 0, MaxRecords: 0,

		Endpoint:     endpoint,
		TenantHeader: "",
		Timeout:      0,
		Limit:        0,
		Direction:    "",
	})
}

// logQLQuery builds a logs query whose plan is a simple stream selector; the
// dispatch tests exercise response parsing, so the selector content is
// immaterial (the upstream body is canned).
func logQLQuery() *qdata.Query {
	return &qdata.Query{Plan: qdata.Plan(logsSelect(eq("job", "api")))}
}

func TestDispatchStreams(t *testing.T) {
	t.Parallel()

	body := `{"status":"success","data":{"resultType":"streams","result":[` +
		`{"stream":{"job":"api","level":"info"},"values":[` +
		`["1700000000000000000","hello"],["1700000000000000001","world"]]}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), logQLQuery())
	require.NoError(t, err)

	assert.Equal(t, qdata.SignalLogs, result.GetSignal())

	records := result.GetLogs().GetRecords()
	require.Len(t, records, 2)
	assert.Equal(t, "hello", records[0].GetBody().GetStringValue())
	assert.Equal(t, int64(1700000000000000000), records[0].GetStart().AsTime().UnixNano())

	value, ok := qdata.AttrGet(records[0].GetAttributes(), "level")
	require.True(t, ok, "stream label should become a log attribute")
	assert.Equal(t, "info", value.GetStringValue())
}

func TestDispatchMetrics(t *testing.T) {
	t.Parallel()

	// LogQL metric queries (e.g. rate()) return a matrix, mapped to metrics.
	body := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"level":"error"},"values":[[1700000000,"1"],[1700000060,"2"]]}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(
		context.Background(),
		logQLQuery(),
	)
	require.NoError(t, err)

	assert.Equal(t, qdata.SignalMetrics, result.GetSignal())

	series := result.GetMetrics().GetSeries()
	require.Len(t, series, 1)
	assert.Len(t, series[0].GetPoints(), 2)
}

func TestDispatchRejectsUnsupportedResultType(t *testing.T) {
	t.Parallel()

	for _, test := range []struct{ resultType, payload string }{
		{resultType: "scalar", payload: `[1700000000,"4"]`},
		{resultType: "unknown", payload: `[]`},
	} {
		t.Run(test.resultType, func(t *testing.T) {
			t.Parallel()

			body := `{"status":"success","data":{"resultType":"` + test.resultType + `","result":` + test.payload + `}}`
			server := newServer(t, http.StatusOK, body)

			result, err := newDispatcher(server.URL).Dispatch(t.Context(), logQLQuery())
			require.ErrorContains(t, err, "unsupported result type")
			assert.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
			assert.Nil(t, result)
		})
	}
}

// captureQuery runs a request against a server that records the `query` form
// value and returns an empty streams body.
func captureQuery(t *testing.T, query *qdata.Query) string {
	t.Helper()

	var got string

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		request.Body = http.MaxBytesReader(writer, request.Body, 1<<20)
		_ = request.ParseForm()
		got = request.Form.Get("query")

		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[]}}`))
	}))
	t.Cleanup(server.Close)

	_, err := newDispatcher(server.URL).Dispatch(context.Background(), query)
	require.NoError(t, err)

	return got
}

// logsSelect builds a logs Select over an AND of the given matchers.
func logsSelect(matchers ...*qdata.LabelMatcher) *qdata.Node {
	preds := make([]*qdata.Predicate, 0, len(matchers))
	for _, matcher := range matchers {
		preds = append(preds, qdata.LeafPredicate(matcher))
	}

	return qdata.SelectNode(qdata.SignalLogs, qdata.BoolPredicate(qdata.BoolAnd, preds...))
}

func eq(name, value string) *qdata.LabelMatcher {
	return &qdata.LabelMatcher{Name: name, Op: qdata.MatchEqual, Value: value}
}

func TestDispatchRendersPlan(t *testing.T) {
	t.Parallel()

	stream := logsSelect(eq("job", "api"))
	withLine := qdata.SelectNode(qdata.SignalLogs,
		qdata.LeafPredicate(eq("job", "api")), qdata.LineFilter(qdata.MatchEqual, "error"))
	rateNode := qdata.TimeAggNode(qdata.TimeAggRate, 5*time.Minute, stream)
	sumByRate := qdata.Plan(qdata.AggregateNode(qdata.AggSum, []string{"job"}, nil, 0, rateNode))

	cases := []struct {
		name string
		plan *qdata.QueryPlan
		want string
	}{
		{"stream selector", qdata.Plan(stream), `{job="api"}`},
		{"line filter", qdata.Plan(withLine), `{job="api"} |= "error"`},
		{"rate over selector", qdata.Plan(rateNode), `rate({job="api"}[300s])`},
		{"sum by rate", sumByRate, `sum by(job)(rate({job="api"}[300s]))`},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, testCase.want, captureQuery(t, &qdata.Query{Plan: testCase.plan}))
		})
	}
}

func TestDispatchRejectsUnrenderablePlan(t *testing.T) {
	t.Parallel()

	orSelector := qdata.SelectNode(qdata.SignalLogs,
		qdata.BoolPredicate(qdata.BoolOr, qdata.LeafPredicate(eq("a", "1")), qdata.LeafPredicate(eq("b", "2"))))

	cases := map[string]*qdata.QueryPlan{
		"metrics signal": qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, qdata.LeafPredicate(eq("__name__", "up")))),
		"or selector":    qdata.Plan(orSelector),
		"empty selector": qdata.Plan(qdata.SelectNode(qdata.SignalLogs, nil)),
	}

	for name, plan := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("upstream must not be called for an unrenderable plan")
			}))
			t.Cleanup(server.Close)

			_, err := newDispatcher(server.URL).Dispatch(context.Background(), &qdata.Query{Plan: plan})
			require.Error(t, err)
		})
	}
}

func TestDispatchUpstreamError(t *testing.T) {
	t.Parallel()

	server := newServer(t, http.StatusInternalServerError, "boom")

	_, err := newDispatcher(server.URL).Dispatch(context.Background(), logQLQuery())
	require.Error(t, err, "upstream 500 should be an error")
}

func TestDispatchForwardsTenantAndUsesRange(t *testing.T) {
	t.Parallel()

	var (
		gotTenant string
		gotPath   string
	)

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		gotTenant = request.Header.Get(lokidispatcher.DefaultTenantHeader)
		gotPath = request.URL.Path

		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[]}}`))
	}))
	t.Cleanup(server.Close)

	query := logQLQuery()
	query.Context = qdata.ContextRange
	qdata.SetTenantID(query, "acme")

	_, err := newDispatcher(server.URL).Dispatch(context.Background(), query)
	require.NoError(t, err)

	assert.Equal(t, "acme", gotTenant, "resolved tenant must be forwarded upstream")
	assert.Equal(t, "/loki/api/v1/query_range", gotPath, "range context must hit the range endpoint")
}

func TestDispatchStreamsWithStructuredMetadata(t *testing.T) {
	t.Parallel()

	// Loki 3.x entries can carry a third element: an object of structured
	// metadata. It must decode (not error) and merge as per-record attributes.
	body := `{"status":"success","data":{"resultType":"streams","result":[` +
		`{"stream":{"job":"api"},"values":[` +
		`["1700000000000000000","hello",{"trace_id":"abc"}]]}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), logQLQuery())
	require.NoError(t, err)

	records := result.GetLogs().GetRecords()
	require.Len(t, records, 1)
	assert.Equal(t, "hello", records[0].GetBody().GetStringValue())

	traceID, ok := qdata.AttrGet(records[0].GetAttributes(), "trace_id")
	require.True(t, ok, "structured metadata should become a per-record attribute")
	assert.Equal(t, "abc", traceID.GetStringValue())
}

func TestDispatchStreamRecordsHaveIndependentAttributes(t *testing.T) {
	t.Parallel()

	// Two entries in one stream share labels but must not share the same
	// attribute list: mutating one record's attributes must not affect the other.
	body := `{"status":"success","data":{"resultType":"streams","result":[` +
		`{"stream":{"job":"api"},"values":[` +
		`["1700000000000000000","a"],["1700000000000000001","b"]]}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), logQLQuery())
	require.NoError(t, err)

	records := result.GetLogs().GetRecords()
	require.Len(t, records, 2)

	// Delete the shared label from the first record only.
	qdata.AttrDelete(records[0].GetAttributes(), "job")

	_, gone := qdata.AttrGet(records[0].GetAttributes(), "job")
	assert.False(t, gone, "label removed from record[0]")

	_, kept := qdata.AttrGet(records[1].GetAttributes(), "job")
	assert.True(t, kept, "record[1] attributes must be independent of record[0]")
}

func TestValidateRejectsBadConfig(t *testing.T) {
	t.Parallel()

	require.Error(t, lokidispatcher.Validate(lokidispatcher.Config{
		MaxResponseBytes: 0, MaxSeries: 0, MaxSamples: 0, MaxRecords: 0,

		Endpoint: "", TenantHeader: "", Timeout: 0, Limit: 0, Direction: "sideways",
	}), "unknown direction must be rejected")

	require.Error(t, lokidispatcher.Validate(lokidispatcher.Config{
		MaxResponseBytes: 0, MaxSeries: 0, MaxSamples: 0, MaxRecords: 0,

		Endpoint: "", TenantHeader: "", Timeout: 0, Limit: -1, Direction: "",
	}), "negative limit must be rejected")

	require.NoError(t, lokidispatcher.Validate(lokidispatcher.Config{
		MaxResponseBytes: 0, MaxSeries: 0, MaxSamples: 0, MaxRecords: 0,

		Endpoint: "", TenantHeader: "", Timeout: 0, Limit: 100, Direction: "backward",
	}), "well-formed config must pass")
}

// TestDispatchRejectsInjectedIdentifiers covers issue #64: plan identifiers are
// interpolated into the LogQL text with no quoting delimiter, so one carrying
// LogQL syntax used to close its construct and append a second stream selector —
// one the enforced tenant matchers never reach. Every identifier site must now
// fail closed before the upstream is contacted.
func TestDispatchRejectsInjectedIdentifiers(t *testing.T) {
	t.Parallel()

	// A stream selector that escapes its own braces: the enforced tenant matcher
	// sorts into the left side, leaving `or {job="secret"}` completely unscoped.
	escaping := logsSelect(eq("tenant", "acme"), eq(`zz="1"} or {job`, "secret"))
	apiSelect := logsSelect(eq("job", "api"))

	cases := map[string]*qdata.QueryPlan{
		"stream label escapes the selector": qdata.Plan(escaping),
		"stream label with whitespace":      qdata.Plan(logsSelect(eq("job name", "api"))),
		"empty stream label":                qdata.Plan(logsSelect(eq("", "api"))),
		"dotted attribute name":             qdata.Plan(logsSelect(eq("http.status_code", "200"))),
		"grouping label escapes by()": qdata.Plan(
			qdata.AggregateNode(qdata.AggSum, []string{`a) or {job="secret"} # `}, nil, 0, apiSelect)),
		"without label escapes": qdata.Plan(
			qdata.AggregateNode(qdata.AggSum, nil, []string{`a) or {job="secret"} # `}, 0, apiSelect)),
		"function name is arbitrary logql": qdata.Plan(
			qdata.FunctionNode(`abs(1) or {job="secret"} or abs`, nil)),
	}

	for name, plan := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("upstream must not be called for a plan with an invalid identifier")
			}))
			t.Cleanup(server.Close)

			_, err := newDispatcher(server.URL).Dispatch(context.Background(), &qdata.Query{Plan: plan})
			require.Error(t, err)
			assert.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err),
				"an unrenderable identifier is the caller's fault, not the upstream's")
		})
	}
}

// TestDispatchAcceptsOrdinaryIdentifiers guards the fix against over-blocking:
// the identifiers real LogQL uses must keep rendering.
func TestDispatchAcceptsOrdinaryIdentifiers(t *testing.T) {
	t.Parallel()

	plan := qdata.Plan(qdata.AggregateNode(qdata.AggSum, []string{"job", "_x", "a1"}, nil, 0,
		logsSelect(eq("job", "api"), eq("level", "info"))))

	assert.Equal(t, `sum by(job,_x,a1)({job="api",level="info"})`,
		captureQuery(t, &qdata.Query{Plan: plan}))
}

func TestUpstreamErrorClassification(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name   string
		status int
		code   qerror.Code
	}{
		{name: "bad query", status: http.StatusBadRequest, code: qerror.CodeInvalidArgument},
		{name: "execution", status: http.StatusUnprocessableEntity, code: qerror.CodeQueryExecution},
		{name: "quota", status: http.StatusTooManyRequests, code: qerror.CodeResourceExhausted},
		{name: "unauthorized backend", status: http.StatusUnauthorized, code: qerror.CodeUnavailable},
		{name: "forbidden backend", status: http.StatusForbidden, code: qerror.CodeUnavailable},
		{name: "backend failure", status: http.StatusServiceUnavailable, code: qerror.CodeUnavailable},
		{name: "timeout", status: http.StatusGatewayTimeout, code: qerror.CodeDeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			server := newServer(t, test.status, "upstream error")
			_, err := newDispatcher(server.URL).Dispatch(t.Context(), logQLQuery())
			require.Error(t, err)
			assert.Equal(t, test.code, qerror.CodeOf(err))
		})
	}
}

func TestCanceledRequest(t *testing.T) {
	t.Parallel()

	server := newServer(t, http.StatusOK, "")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := newDispatcher(server.URL).Dispatch(ctx, logQLQuery())
	require.Error(t, err)
	assert.Equal(t, qerror.CodeCanceled, qerror.CodeOf(err))
}

func TestExpiredDeadline(t *testing.T) {
	t.Parallel()

	server := newServer(t, http.StatusOK, "")

	ctx, cancel := context.WithDeadline(t.Context(), time.Time{})
	defer cancel()

	_, err := newDispatcher(server.URL).Dispatch(ctx, logQLQuery())
	require.Error(t, err)
	assert.Equal(t, qerror.CodeDeadlineExceeded, qerror.CodeOf(err))
}

func TestDispatchPreservesExplicitTimeBounds(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name       string
		context    qdatav1.QueryContext
		start, end *timestamppb.Timestamp
		want       url.Values
	}{
		{name: "instant epoch", context: qdata.ContextInstant, start: nil,
			end: timestamppb.New(time.Unix(0, 0)), want: url.Values{"time": {"0"}}},
		{name: "fractional second", context: qdata.ContextInstant, start: nil,
			end: timestamppb.New(time.Unix(0, int64(time.Millisecond))), want: url.Values{"time": {"1970-01-01T00:00:00.001Z"}}},
		{name: "range across epoch", context: qdata.ContextRange, start: timestamppb.New(time.Unix(-1, 0)),
			end: timestamppb.New(time.Unix(0, 0)), want: url.Values{"start": {"1969-12-31T23:59:59Z"}, "end": {"0"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			captured := make(chan url.Values, 1)
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				request.Body = http.MaxBytesReader(writer, request.Body, 1<<20)
				_ = request.ParseForm()

				captured <- request.Form

				_, _ = writer.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[]}}`))
			}))
			t.Cleanup(server.Close)

			query := logQLQuery()
			query.Context = test.context
			query.Range = &qdata.TimeRange{Start: test.start, End: test.end}

			_, err := newDispatcher(server.URL).Dispatch(t.Context(), query)
			require.NoError(t, err)

			form := <-captured
			for key, values := range test.want {
				assert.Equal(t, values, form[key], key)
			}
		})
	}
}

func TestDispatchRejectsOverflowingTimestamp(t *testing.T) {
	t.Parallel()

	query := logQLQuery()
	query.Range = &qdata.TimeRange{End: timestamppb.New(time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC))}

	result, err := newDispatcher("http://unused.invalid").Dispatch(t.Context(), query)
	require.ErrorContains(t, err, "does not fit Unix nanoseconds")
	assert.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
	assert.Nil(t, result)
}
