package lokidispatcher_test

import (
	"net/http"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestMalformedEntries(t *testing.T) {
	t.Parallel()

	const (
		prefix = `{"status":"success","data":{"resultType":"streams","result":[{"values":[["1","ok"],`
		suffix = `]}]}}`
	)

	for name, entry := range map[string]string{
		"timestamp": `["bad","lost"],["3",123]`, "line": `["3",123]`, "null": `["3",null]`,
		"metadata": `["3","",{"k":null}]`, "truncated": `["3"]`, "extra": `["3","",{},{}]`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newServer(t, http.StatusOK, prefix+entry+suffix)
			result, err := newDispatcher(server.URL).Dispatch(t.Context(), logQLQuery())
			require.Error(t, err)
			require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
			require.Nil(t, result)
		})
	}

	server := newServer(t, http.StatusOK, prefix+`["3","",{"k":"v"}]`+suffix)
	result, err := newDispatcher(server.URL).Dispatch(t.Context(), logQLQuery())
	require.NoError(t, err)
	require.Len(t, result.GetLogs().GetRecords(), 2)
	require.Empty(t, result.GetLogs().GetRecords()[1].GetBody().GetStringValue())
}

func TestMalformedStreamContainers(t *testing.T) {
	t.Parallel()

	const prefix = `{"status":"success","data":{"resultType":"streams","result":`

	for name, payload := range map[string]string{
		"null": "null", "null stream": "[null]", "null values": `[{"values":null}]`,
		"null labels":         `[{"stream":null,"values":[["1","hello"]]}]`,
		"null label":          `[{"stream":{"job":null},"values":[["1","hello"]]}]`,
		"missing after valid": `[{"values":[["1","hello"]]},{}]`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newServer(t, http.StatusOK, prefix+payload+"}}")
			result, err := newDispatcher(server.URL).Dispatch(t.Context(), logQLQuery())
			require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
			require.Nil(t, result)
		})
	}

	server := newServer(t, http.StatusOK, prefix+`[{"values":[]}]}}`)
	result, err := newDispatcher(server.URL).Dispatch(t.Context(), logQLQuery())
	require.NoError(t, err)
	require.NotNil(t, result.GetLogs())
}
