package prometheusacceptor_test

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

	"github.com/minuk-dev/opentelemetry-querier/acceptor/prometheusacceptor"
	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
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
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
	Warnings  []string `json:"warnings"`
	ErrorType string   `json:"errorType"`
}

func metricsResult() *qdata.Result {
	series := &qdata.MetricSeries{
		Name:       "up",
		Type:       qdata.MetricUnknown,
		Attributes: qdata.NewAttrs("job", qdata.Str("api")),
		Points: []*qdata.MetricPoint{{
			End:   timestamppb.New(time.Unix(1700000000, 0)),
			Value: qdata.Double(1),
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

	server := httptest.NewServer(prometheusacceptor.New(prometheusacceptor.Config{Endpoint: ""}, handler).Handler())
	t.Cleanup(server.Close)

	return server
}

func getJSON(t *testing.T, url string) (int, apiResponse) {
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

	err = json.NewDecoder(resp.Body).Decode(&decoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	return resp.StatusCode, decoded
}

func TestInstantQueryReturnsVector(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: metricsResult(), err: nil})

	status, body := getJSON(t, server.URL+"/api/v1/query?query=up")
	if status != http.StatusOK || body.Status != "success" {
		t.Fatalf("status = %d %q", status, body.Status)
	}

	if body.Data.ResultType != "vector" {
		t.Fatalf("resultType = %q, want vector", body.Data.ResultType)
	}

	if len(body.Data.Result) != 1 || body.Data.Result[0].Metric["__name__"] != "up" {
		t.Fatalf("result = %+v", body.Data.Result)
	}

	if len(body.Data.Result[0].Value) != 2 {
		t.Fatalf("value = %+v, want [ts, val]", body.Data.Result[0].Value)
	}
}

func TestRangeQueryReturnsMatrix(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: metricsResult(), err: nil})

	status, body := getJSON(t, server.URL+"/api/v1/query_range?query=up&start=1700000000&end=1700000100&step=60")
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}

	if body.Data.ResultType != "matrix" {
		t.Fatalf("resultType = %q, want matrix", body.Data.ResultType)
	}

	if len(body.Data.Result) != 1 || len(body.Data.Result[0].Values) != 1 {
		t.Fatalf("result = %+v", body.Data.Result)
	}
}

func TestTableResultRendersGenericTable(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: tableResult(), err: nil})

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL+"/api/v1/query?query=up", nil)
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
	// A cross-signal join row renders column-aligned; the absent "log" cell is null.
	assert.Equal(t, [][]any{
		{"api", 0.5, "boom"},
		{"web", float64(0), nil},
	}, body.Data.Rows)
}

func TestMissingQueryIsBadRequest(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: nil, err: nil})

	status, body := getJSON(t, server.URL+"/api/v1/query")
	if status != http.StatusBadRequest || body.Status != "error" {
		t.Fatalf("status = %d %q, want 400 error", status, body.Status)
	}
}

func TestHandlerErrorMapsStatus(t *testing.T) {
	t.Parallel()

	server := serve(t, stubHandler{result: nil, err: qerror.New(qerror.CodeUnauthenticated, "nope")})

	status, body := getJSON(t, server.URL+"/api/v1/query?query=up")
	if status != http.StatusUnauthorized || body.ErrorType != "unauthorized" {
		t.Fatalf("status = %d errorType = %q, want 401 unauthorized", status, body.ErrorType)
	}
}

// capturingHandler records the query it receives so a test can inspect the plan
// the acceptor built.
type capturingHandler struct {
	seen *qdata.Query
}

func (h *capturingHandler) Handle(_ context.Context, query *qdata.Query) (*qdata.Result, error) {
	h.seen = query

	return metricsResult(), nil
}

// matcherMap flattens a Select filter into a name->value map for assertions.
func matcherMap(t *testing.T, filter *qdata.Predicate) map[string]string {
	t.Helper()

	matchers, ok := qdata.FlattenConjunction([]*qdata.Predicate{filter})
	require.True(t, ok, "filter should flatten to a conjunction")

	out := map[string]string{}
	for _, matcher := range matchers {
		out[matcher.GetName()] = matcher.GetValue()
	}

	return out
}

func TestParsesSelectorToPlan(t *testing.T) {
	t.Parallel()

	handler := &capturingHandler{seen: nil}
	server := serve(t, handler)

	status, _ := getJSON(t, server.URL+`/api/v1/query?query=up{job="api"}`)
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}

	sel := handler.seen.GetPlan().GetRoot().GetSelect()
	if sel == nil {
		t.Fatalf("root should be a Select, plan = %+v", handler.seen.GetPlan())
	}

	assert.Equal(t, qdata.SignalMetrics, sel.GetSignal())

	labels := matcherMap(t, sel.GetFilter())
	assert.Equal(t, "up", labels["__name__"])
	assert.Equal(t, "api", labels["job"])
}

func TestParsesRateToTimeAgg(t *testing.T) {
	t.Parallel()

	handler := &capturingHandler{seen: nil}
	server := serve(t, handler)

	status, _ := getJSON(t, server.URL+`/api/v1/query?query=rate(http_requests_total[5m])`)
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}

	timeAgg := handler.seen.GetPlan().GetRoot().GetTimeAgg()
	if timeAgg == nil {
		t.Fatalf("root should be a TimeAgg, plan = %+v", handler.seen.GetPlan())
	}

	assert.Equal(t, qdata.TimeAggRate, timeAgg.GetOp())
	assert.Equal(t, 5*time.Minute, timeAgg.GetWindow().AsDuration())

	labels := matcherMap(t, timeAgg.GetInput().GetSelect().GetFilter())
	assert.Equal(t, "http_requests_total", labels["__name__"])
}

func TestRejectsInvalidPromQL(t *testing.T) {
	t.Parallel()

	server := serve(t, &capturingHandler{seen: nil})

	status, body := getJSON(t, server.URL+`/api/v1/query?query=sum(by)(`)
	if status != http.StatusBadRequest || body.Status != "error" {
		t.Fatalf("status = %d %q, want 400 error for unparseable PromQL", status, body.Status)
	}
}

func TestTimeParameters(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name, path string
		status     int
	}{
		{name: "epoch", path: "query?time=0", status: http.StatusOK},
		{name: "pre epoch", path: "query?time=-1", status: http.StatusOK},
		{name: "nan time", path: "query?time=NaN", status: http.StatusBadRequest},
		{name: "infinite time", path: "query?time=" + url.QueryEscape("+Inf"), status: http.StatusBadRequest},
		{name: "overflow time", path: "query?time=1e30", status: http.StatusBadRequest},
		{name: "zero step", path: "query_range?start=0&end=1&step=0", status: http.StatusBadRequest},
		{name: "negative step", path: "query_range?start=0&end=1&step=-1", status: http.StatusBadRequest},
		{name: "nan step", path: "query_range?start=0&end=1&step=NaN", status: http.StatusBadRequest},
		{name: "overflow step", path: "query_range?start=0&end=1&step=1e30", status: http.StatusBadRequest},
		{name: "reversed", path: "query_range?start=2&end=1&step=1", status: http.StatusBadRequest},
		{name: "day", path: "query_range?start=0&end=86400&step=1d", status: http.StatusOK},
		{name: "week", path: "query_range?start=0&end=86400&step=1w", status: http.StatusOK},
		{name: "year", path: "query_range?start=0&end=86400&step=1y", status: http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			acc := prometheusacceptor.New(prometheusacceptor.Config{Endpoint: ""},
				stubHandler{result: metricsResult(), err: nil})
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/"+test.path+"&query=up", nil)
			response := httptest.NewRecorder()
			acc.Handler().ServeHTTP(response, request)
			assert.Equal(t, test.status, response.Code, response.Body.String())
		})
	}
}

func TestRejectsLossyPromQL(t *testing.T) {
	t.Parallel()

	for _, expression := range []string{
		"up offset 5m", "up offset -5m", "up @ 1700000000", "up @ start()", "up @ end()",
		"rate(up[5m] offset 1h)", "rate(up[5m] @ 1700000000)", "up > bool 0",
		"up / on() group_left() up", "sum without() (up)", "topk(1+1, up)", "quantile(1/2, up)",
	} {
		t.Run(expression, func(t *testing.T) {
			t.Parallel()

			called := false
			handler := pipeline.HandlerFunc(func(context.Context, *qdata.Query) (*qdata.Result, error) {
				called = true

				return metricsResult(), nil
			})
			acc := prometheusacceptor.New(prometheusacceptor.Config{Endpoint: ""}, handler)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				"/api/v1/query?query="+url.QueryEscape(expression), nil)
			response := httptest.NewRecorder()
			acc.Handler().ServeHTTP(response, request)
			assert.Equal(t, http.StatusBadRequest, response.Code, response.Body.String())
			assert.False(t, called, "unsupported semantics must not reach the pipeline")
		})
	}
}

func TestNativeErrorClassification(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name      string
		code      qerror.Code
		errorType string
	}{
		{name: "execution", code: qerror.CodeQueryExecution, errorType: "execution"},
		{name: "deadline", code: qerror.CodeDeadlineExceeded, errorType: "timeout"},
		{name: "canceled", code: qerror.CodeCanceled, errorType: "canceled"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			failure := qerror.New(test.code, "backend failure")
			server := serve(t, stubHandler{result: nil, err: failure})
			code, body := getJSON(t, server.URL+"/api/v1/query?query=up")
			assert.Equal(t, failure.HTTPStatus(), code)
			assert.Equal(t, test.errorType, body.ErrorType)
		})
	}
}

func TestMetricTimestampRoundTrip(t *testing.T) {
	t.Parallel()

	for _, seconds := range []float64{10413792000, -11676096000, -0.25, 0, 1700000000.125} {
		points, err := dispatcher.DecodeMetricPoints("vector", []any{seconds, "1"}, nil)
		require.NoError(t, err)

		result := metricsResult()
		result.GetMetrics().GetSeries()[0].Points = points
		server := serve(t, stubHandler{result: result, err: nil})
		status, body := getJSON(t, server.URL+"/api/v1/query?query=up")
		require.Equal(t, http.StatusOK, status)
		require.InDelta(t, seconds, body.Data.Result[0].Value[0], 1e-9)
	}
}
