package elasticsearchdispatcher_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher/elasticsearchdispatcher"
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

func newDispatcher(endpoint string) *elasticsearchdispatcher.Dispatcher {
	return elasticsearchdispatcher.New(elasticsearchdispatcher.Config{
		MaxResponseBytes: 0, MaxRecords: 0,

		Endpoint:  endpoint,
		Index:     "logs-*",
		TimeField: "",
		Size:      0,
		Timeout:   0,
		Username:  "",
		Password:  "",
	})
}

// luceneQuery builds a logs query whose plan is a simple filter; the dispatch
// tests exercise response parsing, so the filter content is immaterial (the
// upstream body is canned).
func luceneQuery() *qdata.Query {
	return &qdata.Query{Plan: qdata.Plan(qdata.SelectNode(qdata.SignalLogs, qdata.LeafPredicate(eq("level", "info"))))}
}

func TestDispatchMapsHitsToLogs(t *testing.T) {
	t.Parallel()

	hit1 := `{"_index":"logs-2026","_id":"a1","_source":` +
		`{"@timestamp":"2026-01-02T03:04:05Z","message":"hello","level":"info"}}`
	hit2 := `{"_index":"logs-2026","_id":"a2","_source":` +
		`{"@timestamp":"2026-01-02T03:04:06Z","message":"world","level":"warn"}}`
	server := newServer(t, http.StatusOK, `{"hits":{"hits":[`+hit1+`,`+hit2+`]}}`)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), luceneQuery())
	require.NoError(t, err)

	assert.Equal(t, qdata.SignalLogs, result.GetSignal())

	records := result.GetLogs().GetRecords()
	require.Len(t, records, 2)
	assert.Equal(t, "hello", records[0].GetBody().GetStringValue())
	assert.Equal(t, "2026-01-02T03:04:05Z", records[0].GetStart().AsTime().UTC().Format("2006-01-02T15:04:05Z"))

	level, ok := qdata.AttrGet(records[0].GetAttributes(), "level")
	require.True(t, ok, "source field should become a log attribute")
	assert.Equal(t, "info", level.GetStringValue())
}

func TestDispatchSetsSortWithUnmappedType(t *testing.T) {
	t.Parallel()

	got := captureBody(t, luceneQuery())

	// The sort must carry unmapped_type so an index missing the time field does
	// not fail the whole search.
	sort, ok := got["sort"].([]any)
	require.True(t, ok, "request must carry a sort")
	require.NotEmpty(t, sort)
	sortField, ok := sort[0].(map[string]any)["@timestamp"].(map[string]any)
	require.True(t, ok, "sort must be keyed on the time field")
	assert.Equal(t, "date", sortField["unmapped_type"], "sort must set unmapped_type to tolerate missing fields")
}

func eq(name, value string) *qdata.LabelMatcher {
	return &qdata.LabelMatcher{Name: name, Op: qdata.MatchEqual, Value: value}
}

// captureBody records the JSON request body sent upstream and returns it decoded.
func captureBody(t *testing.T, query *qdata.Query) map[string]any {
	t.Helper()

	var got map[string]any

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		request.Body = http.MaxBytesReader(writer, request.Body, 1<<20)
		payload, _ := io.ReadAll(request.Body)
		_ = json.Unmarshal(payload, &got)

		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"hits":{"hits":[]}}`))
	}))
	t.Cleanup(server.Close)

	_, err := newDispatcher(server.URL).Dispatch(context.Background(), query)
	require.NoError(t, err)

	return got
}

// firstMust digs out query.bool.must[0] from a decoded _search body.
func firstMust(t *testing.T, body map[string]any) map[string]any {
	t.Helper()

	query, ok := body["query"].(map[string]any)
	require.True(t, ok, "body must carry a query: %+v", body)
	boolQuery, ok := query["bool"].(map[string]any)
	require.True(t, ok, "query must be a bool query")
	must, ok := boolQuery["must"].([]any)
	require.True(t, ok)
	require.NotEmpty(t, must)
	first, ok := must[0].(map[string]any)
	require.True(t, ok)

	return first
}

func TestDispatchRendersPlanLeaf(t *testing.T) {
	t.Parallel()

	// A single equality matcher renders to a term query.
	plan := qdata.Plan(qdata.SelectNode(qdata.SignalLogs, qdata.LeafPredicate(eq("job", "api"))))

	term, ok := firstMust(t, captureBody(t, &qdata.Query{Plan: plan}))["term"].(map[string]any)
	require.True(t, ok, "leaf matcher should render to a term query")
	assert.Equal(t, "api", term["job"])
}

func TestDispatchRendersOrAsShould(t *testing.T) {
	t.Parallel()

	// ES expresses OR natively — no flattening — as should + minimum_should_match.
	orPred := qdata.BoolPredicate(qdata.BoolOr,
		qdata.LeafPredicate(eq("level", "error")), qdata.LeafPredicate(eq("level", "warn")))
	plan := qdata.Plan(qdata.SelectNode(qdata.SignalLogs, orPred))

	boolQuery, ok := firstMust(t, captureBody(t, &qdata.Query{Plan: plan}))["bool"].(map[string]any)
	require.True(t, ok, "OR should render to a bool/should query")

	should, ok := boolQuery["should"].([]any)
	require.True(t, ok)
	assert.Len(t, should, 2)
	assert.EqualValues(t, 1, boolQuery["minimum_should_match"])
}

func TestDispatchRejectsUnrenderablePlan(t *testing.T) {
	t.Parallel()

	metricsSelect := qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, qdata.LeafPredicate(eq("__name__", "up"))))
	aggregate := qdata.Plan(qdata.AggregateNode(qdata.AggSum, nil, nil, 0,
		qdata.SelectNode(qdata.SignalLogs, qdata.LeafPredicate(eq("job", "api")))))

	cases := map[string]*qdata.QueryPlan{
		"metrics signal": metricsSelect,
		"aggregate root": aggregate,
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

	_, err := newDispatcher(server.URL).Dispatch(context.Background(), luceneQuery())
	require.Error(t, err, "upstream 500 should be an error")
}

func TestDispatchDoesNotCopySourceIntoEmptyMessage(t *testing.T) {
	t.Parallel()

	// Source fields remain attributes so response filters can remove or mask them.
	body := `{"hits":{"hits":[{"_index":"i","_id":"1","_source":{"@timestamp":"2026-01-02T03:04:05Z","code":500}}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), luceneQuery())
	require.NoError(t, err)

	records := result.GetLogs().GetRecords()
	require.Len(t, records, 1)
	assert.Empty(t, records[0].GetBody().GetStringValue())

	code, ok := qdata.AttrGet(records[0].GetAttributes(), "code")
	require.True(t, ok)
	assert.Equal(t, "500", code.GetStringValue(), "numeric source field should stringify")
}

func TestNumericEpochMillisTimestamp(t *testing.T) {
	t.Parallel()

	// @timestamp indexed as an epoch-millis number (ES's default numeric date
	// format) must be honored, not silently replaced with time.Now().
	body := `{"hits":{"hits":[{"_index":"i","_id":"1","_source":{"@timestamp":1767322845000,"message":"hi"}}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), luceneQuery())
	require.NoError(t, err)

	records := result.GetLogs().GetRecords()
	require.Len(t, records, 1)
	assert.Equal(t, int64(1767322845000), records[0].GetStart().AsTime().UnixMilli(),
		"numeric epoch-millis @timestamp should map to the record time")
}

func TestLargeIntegerFieldKeepsPrecision(t *testing.T) {
	t.Parallel()

	// A long field beyond float64's exact-integer range must not be rounded.
	body := `{"hits":{"hits":[{"_index":"i","_id":"1","_source":` +
		`{"@timestamp":"2026-01-02T03:04:05Z","message":"hi","event_id":9223372036854775807}}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), luceneQuery())
	require.NoError(t, err)

	records := result.GetLogs().GetRecords()
	require.Len(t, records, 1)

	eventID, ok := qdata.AttrGet(records[0].GetAttributes(), "event_id")
	require.True(t, ok)
	assert.Equal(t, "9223372036854775807", eventID.GetStringValue(),
		"large integer must keep full precision, not round through float64")
}

func TestNestedTraceAndSpanID(t *testing.T) {
	t.Parallel()

	// ECS nests trace.id / span.id as objects; both the nested and flat forms
	// should populate the record.
	body := `{"hits":{"hits":[{"_index":"i","_id":"1","_source":` +
		`{"@timestamp":"2026-01-02T03:04:05Z","message":"hi",` +
		`"trace":{"id":"abc123"},"span.id":"def456"}}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), luceneQuery())
	require.NoError(t, err)

	records := result.GetLogs().GetRecords()
	require.Len(t, records, 1)
	assert.Equal(t, "abc123", records[0].GetTraceId(), "nested trace.id should be resolved")
	assert.Equal(t, "def456", records[0].GetSpanId(), "flat span.id should be resolved")
}

func TestPartialResultsSurfaceAsWarnings(t *testing.T) {
	t.Parallel()

	// A 200 response that timed out with failed shards must still parse, and the
	// partial-result signals must surface as feedback warnings.
	body := `{"timed_out":true,"_shards":{"total":5,"successful":3,"failed":2},` +
		`"hits":{"hits":[{"_index":"i","_id":"1","_source":{"@timestamp":"2026-01-02T03:04:05Z","message":"hi"}}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), luceneQuery())
	require.NoError(t, err)

	require.Len(t, result.GetLogs().GetRecords(), 1, "hits should still be returned")

	notifications := result.GetFeedback().GetNotifications()
	require.Len(t, notifications, 2, "timed_out and shard failure should both warn")

	codes := []string{notifications[0].GetCode(), notifications[1].GetCode()}
	assert.Contains(t, codes, "upstream_timeout")
	assert.Contains(t, codes, "shard_failure")
}

func TestFullResultsHaveNoWarnings(t *testing.T) {
	t.Parallel()

	body := `{"timed_out":false,"_shards":{"total":5,"successful":5,"failed":0},` +
		`"hits":{"hits":[{"_index":"i","_id":"1","_source":{"@timestamp":"2026-01-02T03:04:05Z","message":"hi"}}]}}`
	server := newServer(t, http.StatusOK, body)

	result, err := newDispatcher(server.URL).Dispatch(context.Background(), luceneQuery())
	require.NoError(t, err)

	assert.Empty(t, result.GetFeedback().GetNotifications(), "a complete response must not warn")
}

func TestMalformedSearchMetadataRejected(t *testing.T) {
	t.Parallel()

	for _, body := range []string{
		`{"timed_out":"yes","hits":{"hits":[]}}`,
		`{"hits":{"total":{"relation":"eq"},"hits":[]}}`,
		`{"hits":{"total":{"value":-1,"relation":"eq"},"hits":[]}}`,
		`{"hits":{"total":{"value":1,"relation":"unknown"},"hits":[]}}`,
	} {
		t.Run(body, func(t *testing.T) {
			t.Parallel()

			server := newServer(t, http.StatusOK, body)
			_, err := newDispatcher(server.URL).Dispatch(t.Context(), luceneQuery())
			require.Error(t, err)
		})
	}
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
			_, err := newDispatcher(server.URL).Dispatch(t.Context(), luceneQuery())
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

	_, err := newDispatcher(server.URL).Dispatch(ctx, luceneQuery())
	require.Error(t, err)
	assert.Equal(t, qerror.CodeCanceled, qerror.CodeOf(err))
}

func TestExpiredDeadline(t *testing.T) {
	t.Parallel()

	server := newServer(t, http.StatusOK, "")

	ctx, cancel := context.WithDeadline(t.Context(), time.Time{})
	defer cancel()

	_, err := newDispatcher(server.URL).Dispatch(ctx, luceneQuery())
	require.Error(t, err)
	assert.Equal(t, qerror.CodeDeadlineExceeded, qerror.CodeOf(err))
}

func TestLogSelectionBeforeTruncation(t *testing.T) {
	t.Parallel()

	for direction, order := range map[string]string{"forward": "asc", "backward": "desc", "": "desc"} {
		t.Run("direction="+direction, func(t *testing.T) {
			t.Parallel()

			query := luceneQuery()
			query.LogOptions = &qdata.LogOptions{Direction: direction, Limit: 1}
			body := captureBody(t, query)
			require.InDelta(t, 1, body["size"], 1e-9)

			field := map[string]any{"order": order, "unmapped_type": "date"}
			require.Equal(t, []any{map[string]any{"@timestamp": field}}, body["sort"])
		})
	}

	for _, options := range []*qdata.LogOptions{{Direction: "invalid"}, {Limit: -1}, {Limit: 101}} {
		query := luceneQuery()
		query.LogOptions = options
		_, err := newDispatcher("bad://no-transport").Dispatch(t.Context(), query)
		require.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
	}
}
