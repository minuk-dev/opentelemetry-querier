package oauthauthextension //nolint:testpackage // Tests the TLS introspection client.

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestIntrospection(t *testing.T) {
	t.Parallel()

	for _, scenario := range []struct {
		name, response string
		scopes         []string
		status         int
		code           qerror.Code
	}{
		{"active",
			`{"active":true,"iss":"idp","aud":"querier","sub":"alice","tenant":"team",` +
				`"scope":"query read","exp":%d}`, []string{"query", "read"}, http.StatusOK, qerror.CodeInternal},
		{"inactive", `{"active":false,"exp":%d}`, nil, http.StatusOK, qerror.CodeUnauthenticated},
		{"malformed", `{"active":"yes","exp":%d}`, nil, http.StatusOK, qerror.CodeUnavailable},
		{"truncated", `{"active":true,"exp":%d`, nil, http.StatusOK, qerror.CodeUnavailable},
		{"insufficient scope", `{"active":true,"iss":"idp","aud":"querier","sub":"alice","tenant":"team",` +
			`"scope":"read","exp":%d}`, []string{"read"}, http.StatusOK, qerror.CodeInternal},
		{"wrong audience", `{"active":true,"aud":"elsewhere","iss":"idp","sub":"alice","tenant":"team","exp":%d}`, nil,
			http.StatusOK, qerror.CodeUnauthenticated},
		{"endpoint error", "", nil, http.StatusServiceUnavailable, qerror.CodeUnavailable},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			stub := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				request.Body = http.MaxBytesReader(writer, request.Body, 1024)

				if request.Method != http.MethodPost || request.FormValue("token") != "opaque" {
					t.Error("unexpected introspection request")
				}

				writer.WriteHeader(scenario.status)

				if scenario.response != "" {
					_, _ = fmt.Fprintf(writer, scenario.response, time.Now().Add(time.Minute).Unix())
				}
			}))
			defer stub.Close()

			principal, err := introspect(t.Context(), stub.Client(), IntrospectionConfig{
				Endpoint: stub.URL, Issuer: "idp", Audience: "querier", TenantClaim: "tenant", ClientID: "querier",
				ClientSecretFile: "", Timeout: 0,
			}, "secret", "opaque")
			if scenario.scopes != nil {
				require.NoError(t, err)
				require.Equal(t, scenario.scopes, principal.Scopes)
				require.Equal(t, "alice", principal.Principal)
				require.Equal(t, []string{"team"}, principal.Tenants)
			} else {
				require.Error(t, err)
				require.Equal(t, scenario.code, qerror.CodeOf(err))
				require.NotContains(t, err.Error(), "opaque")
				require.NotContains(t, err.Error(), "secret")
			}
		})
	}
}

func TestIntrospectionTimeout(t *testing.T) {
	t.Parallel()

	unblock := make(chan struct{})

	server := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		select {
		case <-req.Context().Done():
		case <-unblock:
		}
	}))
	defer server.Close()
	defer close(unblock)

	client := server.Client()
	client.Timeout = 100 * time.Millisecond

	var cfg IntrospectionConfig

	cfg.Endpoint = server.URL
	_, err := introspect(t.Context(), client, cfg, "private-secret", "private-token")
	require.Error(t, err)
	require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
	require.NotContains(t, err.Error(), "private")
}
