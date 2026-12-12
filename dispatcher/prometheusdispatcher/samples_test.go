package prometheusdispatcher_test

import (
	"net/http"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestMalformedMetricPairs(t *testing.T) {
	t.Parallel()

	for _, test := range []struct{ name, kind, fields string }{
		{"missing", "vector", `"value":[1]`},
		{"timestamp", "vector", `"value":["one","2"]`},
		{"type", "vector", `"value":[1,2]`},
		{"mixed", "matrix", `"values":[[1,"7"],[2,"oops"]]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			body := `{"status":"success","data":{"resultType":"` + test.kind + `","result":[{` + test.fields + `}]}}`
			server := newServer(t, http.StatusOK, body)
			result, err := newDispatcher(server.URL).Dispatch(t.Context(), metricQuery("up"))
			require.Error(t, err)
			require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
			require.Nil(t, result)
		})
	}

	server := newServer(t, http.StatusOK, `{"status":"success","data":{"resultType":"matrix",
 "result":[{"values":[[1,"NaN"],[2,"+Inf"],[3,"-Inf"]]}]}}`)
	result, err := newDispatcher(server.URL).Dispatch(t.Context(), metricQuery("up"))
	require.NoError(t, err)
	require.Len(t, result.GetMetrics().GetSeries()[0].GetPoints(), 3)
}

func TestNullMetricsAreNotAnEmptyResult(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"matrix", "vector"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			const prefix = `{"status":"success","data":{"resultType":"`

			server := newServer(t, http.StatusOK, prefix+kind+`","result":null}}`)
			result, err := newDispatcher(server.URL).Dispatch(t.Context(), metricQuery("up"))
			require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
			require.Nil(t, result)
			empty := newServer(t, http.StatusOK, prefix+kind+`","result":[]}}`)
			result, err = newDispatcher(empty.URL).Dispatch(t.Context(), metricQuery("up"))
			require.NoError(t, err)
			require.NotNil(t, result.GetMetrics())
		})
	}
}
