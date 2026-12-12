package lokiacceptor_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/minuk-dev/opentelemetry-querier/acceptor/lokiacceptor"
	qdatav1 "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

type stubHandler struct {
	result *qdata.Result
	err    error
}

func (s stubHandler) Handle(_ context.Context, _ *qdata.Query) (*qdata.Result, error) {
	return s.result, s.err
}

type apiResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Stream map[string]string `json:"stream"`
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// logsResult returns two records sharing one label set, so they must collapse
// into a single stream.
func logsResult() *qdata.Result {
	attrs := qdata.NewAttrs("job", qdata.Str("api"))
	stamp := timestamppb.New(time.Unix(0, 1700000000000000000))

	records := []*qdata.LogRecord{
		{Start: stamp, End: stamp, Body: qdata.Str("hello"), Attributes: attrs},
		{Start: stamp, End: stamp, Body: qdata.Str("world"), Attributes: attrs},
	}

	return &qdata.Result{
		Signal: qdata.SignalLogs,
		Data:   &qdatav1.Result_Logs{Logs: &qdata.Logs{Records: records}},
	}
}

func metricsResult() *qdata.Result {
	series := &qdata.MetricSeries{
		Name:       "rate",
		Type:       qdata.MetricUnknown,
		Attributes: qdata.NewAttrs("level", qdata.Str("error")),
		Points: []*qdata.MetricPoint{{
			End:   timestamppb.New(time.Unix(1700000000, 0)),
			Value: qdata.Double(2),
		}},
	}

	return &qdata.Result{
		Signal: qdata.SignalMetrics,
		Data:   &qdatav1.Result_Metrics{Metrics: &qdata.Metrics{Series: []*qdata.MetricSeries{series}}},
	}
}

func tableResult() *qdata.Result {
	table := qdata.NewTable([]string{"service", "error_rate", "log"},
		qdata.NewRow("service", qdata.Str("api"), "error_rate", qdata.Double(0.5), "log", qdata.Str("boom")),
		qdata.NewRow("service", qdata.Str("web"), "error_rate", qdata.Double(0)),
	)

	return qdata.TableResult(table)
}

func serve(t *testing.T, handler pipeline.Handler) *httptest.Server {
	t.Helper()

	server := httptest.NewServer(lokiacceptor.New(lokiacceptor.Config{Endpoint: ""}, handler).Handler())
	t.Cleanup(server.Close)

	return server
}

func get(t *testing.T, url string) (int, apiResponse) {
	t.Helper()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}

	defer func() { _ = resp.Body.Close() }()

	var decoded apiResponse

	// Error responses are plain text; only success bodies are JSON envelopes.
	if resp.StatusCode == http.StatusOK {
		err = json.NewDecoder(resp.Body).Decode(&decoded)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
	}

	return resp.StatusCode, decoded
}

func TestTableResultRendersGenericTable(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: tableResult(), err: nil})

	target := server.URL + `/loki/api/v1/query?query={job="api"}`
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, target, nil)
	require.NoError(t, err)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	var body struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string   `json:"resultType"`
			Columns    []string `json:"columns"`
			Rows       [][]any  `json:"rows"`
		} `json:"data"`
	}

	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "success", body.Status)
	assert.Equal(t, "table", body.Data.ResultType)
	assert.Equal(t, []string{"service", "error_rate", "log"}, body.Data.Columns)
	assert.Equal(t, [][]any{
		{"api", 0.5, "boom"},
		{"web", float64(0), nil},
	}, body.Data.Rows)
}

func TestInstantQueryReturnsStreams(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: logsResult(), err: nil})

	status, body := get(t, server.URL+`/loki/api/v1/query?query={job="api"}`)
	if status != http.StatusOK || body.Status != "success" {
		t.Fatalf("status = %d %q", status, body.Status)
	}

	if body.Data.ResultType != "streams" {
		t.Fatalf("resultType = %q, want streams", body.Data.ResultType)
	}

	// Two records, one label set -> one stream with two entries.
	if len(body.Data.Result) != 1 {
		t.Fatalf("streams = %d, want 1 (records share labels)", len(body.Data.Result))
	}

	if body.Data.Result[0].Stream["job"] != "api" {
		t.Fatalf("stream labels = %+v", body.Data.Result[0].Stream)
	}

	if len(body.Data.Result[0].Values) != 2 {
		t.Fatalf("entries = %d, want 2", len(body.Data.Result[0].Values))
	}
}

func TestStreamsPreserveDistinctLabelSets(t *testing.T) {
	t.Parallel()

	result := logsResult()
	escaped := `x,="\`
	result.GetLogs().Records = []*qdata.LogRecord{
		{End: timestamppb.New(time.Unix(1700000000, 1)), Body: qdata.Str("first"),
			Attributes: qdata.NewAttrs("a", qdata.Str("x,b=y"))},
		{End: timestamppb.New(time.Unix(1700000000, 2)), Body: qdata.Str("second"),
			Attributes: qdata.NewAttrs("a", qdata.Str("x"), "b", qdata.Str("y"))},
		{End: timestamppb.New(time.Unix(1700000000, 3)), Body: qdata.Str("third"),
			Attributes: qdata.NewAttrs("b", qdata.Str("y"), "a", qdata.Str("x"))},
		{End: timestamppb.New(time.Unix(1700000000, 4)), Body: qdata.Str("fourth"),
			Attributes: qdata.NewAttrs("a", qdata.Str(""), "escape", qdata.Str(escaped))},
		{End: timestamppb.New(time.Unix(1700000000, 5)), Body: qdata.Str("fifth")},
	}
	server := serve(t, stubHandler{result: result, err: nil})

	status, body := get(t, server.URL+`/loki/api/v1/query?query={job="api"}`)
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, "streams", body.Data.ResultType)
	streams := body.Data.Result
	require.Len(t, streams, 4)
	assert.Equal(t, map[string]string{"a": "x,b=y"}, streams[0].Stream)
	assert.Equal(t, [][]any{{"1700000000000000001", "first"}}, streams[0].Values)
	assert.Equal(t, map[string]string{"a": "x", "b": "y"}, streams[1].Stream)
	assert.Equal(t, [][]any{{"1700000000000000002", "second"}, {"1700000000000000003", "third"}}, streams[1].Values)
	assert.Equal(t, map[string]string{"a": "", "escape": escaped}, streams[2].Stream)
	assert.Equal(t, [][]any{{"1700000000000000004", "fourth"}}, streams[2].Values)
	assert.Equal(t, map[string]string{}, streams[3].Stream)
	assert.Equal(t, [][]any{{"1700000000000000005", "fifth"}}, streams[3].Values)

	for _, stream := range streams {
		assert.Nil(t, stream.Metric)
	}
}

func TestMetricsResultReturnsMatrix(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: metricsResult(), err: nil})

	url := server.URL + `/loki/api/v1/query_range?query=rate({job="api"}[5m])&start=1700000000&end=1700000100`

	status, body := get(t, url)
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}

	if body.Data.ResultType != "matrix" {
		t.Fatalf("resultType = %q, want matrix", body.Data.ResultType)
	}

	if len(body.Data.Result) != 1 || body.Data.Result[0].Metric["level"] != "error" {
		t.Fatalf("result = %+v", body.Data.Result)
	}
}

func TestMissingQueryIsBadRequest(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: nil, err: nil})

	status, _ := get(t, server.URL+"/loki/api/v1/query")
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", status)
	}
}

func TestHandlerErrorMapsStatus(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: nil, err: qerror.New(qerror.CodeUnauthenticated, "nope")})

	status, _ := get(t, server.URL+`/loki/api/v1/query?query={job="api"}`)
	if status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", status)
	}
}

func TestInstantMetricQueryReturnsVector(t *testing.T) {
	t.Parallel()

	// An instant metric query must be answered as a "vector" with a single
	// "value" per series, not a "matrix" with "values".
	server := serve(t, stubHandler{result: metricsResult(), err: nil})

	status, body := get(t, server.URL+`/loki/api/v1/query?query=sum(rate({job="api"}[5m]))`)
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}

	if body.Data.ResultType != "vector" {
		t.Fatalf("resultType = %q, want vector", body.Data.ResultType)
	}

	if len(body.Data.Result) != 1 || len(body.Data.Result[0].Value) != 2 {
		t.Fatalf("want one series with a single [ts,val] value, got %+v", body.Data.Result)
	}

	if len(body.Data.Result[0].Values) != 0 {
		t.Fatalf("vector series must not carry a matrix 'values' array: %+v", body.Data.Result[0].Values)
	}
}

func TestMetricResponsesKeepEmptyLabelSet(t *testing.T) {
	t.Parallel()

	result := metricsResult()
	series := result.GetMetrics().GetSeries()[0]
	series.Name = ""
	series.Attributes = nil
	server := serve(t, stubHandler{result: result, err: nil})

	query := url.QueryEscape(`sum(rate({job="api"}[5m]))`)
	sample := []any{float64(1700000000), "2"}

	for _, test := range []struct {
		name, path string
		value      []any
		values     [][]any
	}{
		{name: "vector", path: "/loki/api/v1/query?query=", value: sample, values: nil},
		{name: "matrix", path: "/loki/api/v1/query_range?start=1700000000&end=1700000060&query=",
			value: nil, values: [][]any{sample}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			status, body := get(t, server.URL+test.path+query)
			require.Equal(t, http.StatusOK, status)
			assert.Equal(t, test.name, body.Data.ResultType)
			require.Len(t, body.Data.Result, 1)
			entry := body.Data.Result[0]
			assert.Equal(t, map[string]string{}, entry.Metric)
			assert.Nil(t, entry.Stream)
			assert.Equal(t, test.value, entry.Value)
			assert.Equal(t, test.values, entry.Values)
		})
	}
}

// capturingHandler records the query it receives so a test can assert how the
// request was parsed.
type capturingHandler struct {
	result *qdata.Result
	seen   *qdata.Query
}

func (h *capturingHandler) Handle(_ context.Context, query *qdata.Query) (*qdata.Result, error) {
	h.seen = query

	return h.result, nil
}

func TestSecondPrecisionTimestampsParsedAsSeconds(t *testing.T) {
	t.Parallel()

	// A 10-digit integer is Unix seconds (Loki's rule); it must not be read as
	// nanoseconds (which would land in 1970).
	handler := &capturingHandler{result: logsResult(), seen: nil}
	server := serve(t, handler)

	url := server.URL + `/loki/api/v1/query_range?query={job="api"}&start=1700000000&end=1700000100`

	status, _ := get(t, url)
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}

	if handler.seen == nil {
		t.Fatal("handler never called")
	}

	gotStart := handler.seen.GetRange().GetStart().AsTime().UTC()
	if gotStart.Year() != 2023 {
		t.Fatalf("start = %s, want a 2023 instant (1700000000 is Unix seconds)", gotStart)
	}
}

// captureLogQL sends a LogQL instant query and returns the parsed plan's root
// node captured from the pipeline.
func captureLogQL(t *testing.T, logQL string) *qdata.Node {
	t.Helper()

	handler := &capturingHandler{result: logsResult(), seen: nil}
	server := serve(t, handler)

	status, _ := get(t, server.URL+"/loki/api/v1/query?query="+url.QueryEscape(logQL))
	require.Equal(t, http.StatusOK, status)
	require.NotNil(t, handler.seen, "handler was called")

	return handler.seen.GetPlan().GetRoot()
}

func planMatchers(t *testing.T, filter *qdata.Predicate) map[string]string {
	t.Helper()

	matchers, ok := qdata.FlattenConjunction([]*qdata.Predicate{filter})
	require.True(t, ok, "filter should flatten to a conjunction")

	out := map[string]string{}
	for _, matcher := range matchers {
		out[matcher.GetName()] = matcher.GetValue()
	}

	return out
}

func TestParsesStreamSelectorAndLineFilter(t *testing.T) {
	t.Parallel()

	sel := captureLogQL(t, `{job="api", level=~"error|warn"} |= "boom"`).GetSelect()
	require.NotNil(t, sel, "root should be a Select")
	assert.Equal(t, qdata.SignalLogs, sel.GetSignal())

	labels := planMatchers(t, sel.GetFilter())
	assert.Equal(t, "api", labels["job"])
	assert.Equal(t, "error|warn", labels["level"])

	lines := sel.GetLine()
	require.Len(t, lines, 1)
	assert.Equal(t, qdata.MatchEqual, lines[0].GetOp())
	assert.Equal(t, "boom", lines[0].GetValue())
}

func TestParsesRateToTimeAgg(t *testing.T) {
	t.Parallel()

	timeAgg := captureLogQL(t, `rate({job="api"}[5m])`).GetTimeAgg()
	require.NotNil(t, timeAgg, "root should be a TimeAgg")
	assert.Equal(t, qdata.TimeAggRate, timeAgg.GetOp())
	assert.Equal(t, 5*time.Minute, timeAgg.GetWindow().AsDuration())
	assert.Equal(t, "api", planMatchers(t, timeAgg.GetInput().GetSelect().GetFilter())["job"])
}

func TestParsesSumByRate(t *testing.T) {
	t.Parallel()

	aggregate := captureLogQL(t, `sum by(job) (rate({job="api"}[5m]))`).GetAggregate()
	require.NotNil(t, aggregate, "root should be an Aggregate")
	assert.Equal(t, qdata.AggSum, aggregate.GetOp())
	assert.Equal(t, []string{"job"}, aggregate.GetBy())
	assert.NotNil(t, aggregate.GetInput().GetTimeAgg(), "aggregate input should be a TimeAgg")
}

func TestRejectsUnsupportedLogQL(t *testing.T) {
	t.Parallel()

	// A label pipeline (| json) is outside the supported subset -> 400.
	handler := &capturingHandler{result: logsResult(), seen: nil}
	server := serve(t, handler)

	status, _ := get(t, server.URL+"/loki/api/v1/query?query="+url.QueryEscape(`{job="api"} | json`))
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Nil(t, handler.seen, "pipeline must not run for an unparseable query")
}

func TestRejectsUnexpectedCharacterWithoutHanging(t *testing.T) {
	t.Parallel()

	// A stray character must be rejected with 400 and must NOT hang the tokenizer
	// (regression: the default branch could fail to advance and spin forever).
	handler := &capturingHandler{result: logsResult(), seen: nil}
	server := serve(t, handler)

	for _, query := range []string{`1+1`, `{job="api"}.`, `{job="api"}@`} {
		done := make(chan int, 1)

		go func() {
			status, _ := get(t, server.URL+"/loki/api/v1/query?query="+url.QueryEscape(query))
			done <- status
		}()

		select {
		case status := <-done:
			assert.Equal(t, http.StatusBadRequest, status, "query %q", query)
		case <-time.After(3 * time.Second):
			t.Fatalf("tokenizer hung on %q (infinite loop)", query)
		}
	}
}

func TestRejectsVectorAggOverRawStream(t *testing.T) {
	t.Parallel()

	// sum over a raw log stream is invalid LogQL and must be rejected up front.
	handler := &capturingHandler{result: logsResult(), seen: nil}
	server := serve(t, handler)

	status, _ := get(t, server.URL+"/loki/api/v1/query?query="+url.QueryEscape(`sum({job="api"})`))
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Nil(t, handler.seen)
}

func TestRejectsMalformedAggParam(t *testing.T) {
	t.Parallel()

	handler := &capturingHandler{result: logsResult(), seen: nil}
	server := serve(t, handler)

	status, _ := get(t, server.URL+"/loki/api/v1/query?query="+url.QueryEscape(`topk(5.5.5, rate({job="api"}[5m]))`))
	assert.Equal(t, http.StatusBadRequest, status)
}

func TestRejectsMissingCommaBetweenMatchers(t *testing.T) {
	t.Parallel()

	handler := &capturingHandler{result: logsResult(), seen: nil}
	server := serve(t, handler)

	status, _ := get(t, server.URL+"/loki/api/v1/query?query="+url.QueryEscape(`{job="api" level="error"}`))
	assert.Equal(t, http.StatusBadRequest, status)
}

func TestStringLiterals(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		literal string
		want    string
		valid   bool
	}{
		{name: "newline", literal: `"hello\nworld"`, want: "hello\nworld", valid: true},
		{name: "tab", literal: `"hello\tworld"`, want: "hello\tworld", valid: true},
		{name: "quote", literal: `"a\"b"`, want: "a\"b", valid: true},
		{name: "backslash", literal: `"a\\b"`, want: `a\b`, valid: true},
		{name: "unicode", literal: `"\u0041"`, want: "A", valid: true},
		{name: "raw", literal: "`hello\\nworld`", want: `hello\nworld`, valid: true},
		{name: "invalid escape", literal: `"\q"`, want: "", valid: false},
		{name: "unterminated", literal: `"hello`, want: "", valid: false},
		{name: "dangling escape", literal: `"hello\`, want: "", valid: false},
		{name: "unterminated raw", literal: "`hello", want: "", valid: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			var seen *qdata.Query

			handler := pipeline.HandlerFunc(func(_ context.Context, query *qdata.Query) (*qdata.Result, error) {
				seen = query

				return logsResult(), nil
			})
			acc := lokiacceptor.New(lokiacceptor.Config{Endpoint: ""}, handler)
			expression := `{app="api"} |= ` + test.literal
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				"/loki/api/v1/query?query="+url.QueryEscape(expression), nil)
			response := httptest.NewRecorder()
			acc.Handler().ServeHTTP(response, request)

			if !test.valid {
				assert.Equal(t, http.StatusBadRequest, response.Code)
				assert.Nil(t, seen)

				return
			}

			require.Equal(t, http.StatusOK, response.Code, response.Body.String())

			filters := seen.GetPlan().GetRoot().GetSelect().GetLine()
			require.Len(t, filters, 1)
			assert.Equal(t, test.want, filters[0].GetValue())
		})
	}
}

func TestEmptyResultsPreserveResultType(t *testing.T) {
	t.Parallel()

	metrics := &qdata.Result{Data: &qdatav1.Result_Metrics{Metrics: &qdata.Metrics{}}}
	logs := &qdata.Result{Data: &qdatav1.Result_Logs{Logs: &qdata.Logs{}}}

	for _, test := range []struct {
		name, path string
		result     *qdata.Result
	}{
		{name: "vector", path: "/loki/api/v1/query?query=rate(%7Bjob%3D%22api%22%7D%5B5m%5D)", result: metrics},
		{name: "matrix", result: metrics,
			path: "/loki/api/v1/query_range?start=1700000000&end=1700000060&query=rate(%7Bjob%3D%22api%22%7D%5B5m%5D)"},
		{name: "streams", path: "/loki/api/v1/query?query=%7Bjob%3D%22api%22%7D", result: logs},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			server := serve(t, stubHandler{result: test.result, err: nil})
			status, body := get(t, server.URL+test.path)

			if status != http.StatusOK || body.Data.ResultType != test.name || len(body.Data.Result) != 0 {
				t.Fatalf("status %d, want empty %s, got %+v", status, test.name, body.Data)
			}

			assert.NotNil(t, body.Data.Result, "result must be a JSON array")
		})
	}
}

func TestMetricTimestampOutput(t *testing.T) {
	t.Parallel()

	for _, seconds := range []int64{16725225600, 10413792000, -11676096000, -1, 0, 1700000000} {
		result := metricsResult()
		result.GetMetrics().GetSeries()[0].GetPoints()[0].End = timestamppb.New(time.Unix(seconds, 750000000))
		server := serve(t, stubHandler{result: result, err: nil})

		query := url.QueryEscape(`sum(rate({job="api"}[5m]))`)
		paths := []string{"/loki/api/v1/query?query=", "/loki/api/v1/query_range?start=1700000000&end=1700000060&query="}

		for _, path := range paths {
			status, body := get(t, server.URL+path+query)
			require.Equal(t, http.StatusOK, status)
			require.Len(t, body.Data.Result, 1)

			entry := body.Data.Result[0]
			if body.Data.ResultType == "matrix" {
				require.Len(t, entry.Values, 1)
				entry.Value = entry.Values[0]
			}

			require.Len(t, entry.Value, 2)
			assert.InDelta(t, float64(seconds)+0.75, entry.Value[0], 1e-9)
		}
	}
}

func TestFractionalTimestampBounds(t *testing.T) {
	t.Parallel()

	handler := &capturingHandler{result: logsResult(), seen: nil}
	server := serve(t, handler)
	endpoint := server.URL + `/loki/api/v1/query?query={job="api"}&time=`
	status, _ := get(t, endpoint+"1.0e30")
	require.Equal(t, http.StatusBadRequest, status)
	require.Nil(t, handler.seen)

	status, _ = get(t, endpoint+"-1.000000001")
	require.Equal(t, http.StatusOK, status)
	require.NotNil(t, handler.seen)
	require.Equal(t, int64(-1000000001), handler.seen.GetRange().GetEnd().AsTime().UnixNano())
}
