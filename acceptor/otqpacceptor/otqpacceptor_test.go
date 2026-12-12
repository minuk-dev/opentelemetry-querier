package otqpacceptor_test

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/minuk-dev/opentelemetry-querier/acceptor/otqpacceptor"
	otqpv1 "github.com/minuk-dev/opentelemetry-querier/gen/otqp/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

const subjectHeader = "X-Scope-User"

// startGRPC boots an OTQP gRPC acceptor on an ephemeral port with the given
// handler and returns a connected client conn. The query seen by the handler is
// delivered on the provided channel. Cleanup is registered on t.
func startGRPC(t *testing.T, seen chan<- *qdata.Query) *grpc.ClientConn {
	t.Helper()

	handler := pipeline.HandlerFunc(func(_ context.Context, query *qdata.Query) (*qdata.Result, error) {
		seen <- query

		return &qdata.Result{}, nil
	})

	acceptor := otqpacceptor.New(otqpacceptor.Config{GRPCEndpoint: "127.0.0.1:0", HTTPEndpoint: ""}, handler)
	require.NoError(t, acceptor.Start(context.Background(), nil))
	t.Cleanup(func() { _ = acceptor.Shutdown(context.Background()) })

	// GRPCListenAddr resolves the ephemeral port the acceptor actually bound, so
	// the test never has to pick a port and race to re-bind it.
	conn, err := grpc.NewClient(acceptor.GRPCListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

// startHTTP boots an OTQP HTTP acceptor on an ephemeral port and returns the
// base URL of its query endpoint. The query seen by the handler is delivered on
// the provided channel. Cleanup is registered on t.
func startHTTP(t *testing.T, seen chan<- *qdata.Query) string {
	t.Helper()

	handler := pipeline.HandlerFunc(func(_ context.Context, query *qdata.Query) (*qdata.Result, error) {
		seen <- query

		return &qdata.Result{}, nil
	})

	acceptor := otqpacceptor.New(otqpacceptor.Config{GRPCEndpoint: "", HTTPEndpoint: "127.0.0.1:0"}, handler)
	require.NoError(t, acceptor.Start(context.Background(), nil))
	t.Cleanup(func() { _ = acceptor.Shutdown(context.Background()) })

	return "http://" + acceptor.HTTPListenAddr() + otqpacceptor.HTTPQueryPath
}

func TestHTTPQueryRequestBodyLimit(t *testing.T) {
	t.Parallel()

	const limit = 4 << 20

	seen := make(chan *qdata.Query, 2)
	endpoint := startHTTP(t, seen)

	for _, test := range []struct {
		contentType string
		prefix      string
		size        int
		want        int
	}{
		{contentType: "application/json", prefix: `{"query":{}}`, size: limit, want: http.StatusOK},
		{contentType: "application/json", prefix: `{"query":{}}`, size: limit + 1, want: http.StatusRequestEntityTooLarge},
		{contentType: "application/x-protobuf", prefix: "", size: limit + 1, want: http.StatusRequestEntityTooLarge},
	} {
		body := test.prefix + strings.Repeat(" ", test.size-len(test.prefix))

		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint, strings.NewReader(body))
		require.NoError(t, err)
		request.Header.Set("Content-Type", test.contentType)

		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		assert.Equal(t, test.want, response.StatusCode, test.contentType)
		require.NoError(t, response.Body.Close())
	}

	assert.Len(t, seen, 1, "only the request within the limit reaches the pipeline")
}

// waitForQuery returns the query the handler saw, failing if it never arrived.
func waitForQuery(t *testing.T, seen <-chan *qdata.Query) *qdata.Query {
	t.Helper()

	select {
	case query := <-seen:
		return query
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not invoked")

		return nil
	}
}

// TestGRPCInjectsMetadataAsHeaders is the end-to-end regression test for the gRPC
// header gap: a gRPC client sends credentials as metadata, not in the request
// body, so both the unary and the streaming handler must carry that metadata
// onto the query as headers or header-based processors (auth, tenant) see
// nothing over gRPC.
func TestGRPCInjectsMetadataAsHeaders(t *testing.T) {
	t.Parallel()

	// Both RPCs must inject metadata, so the regression runs against each.
	invokers := []struct {
		name string
		call func(t *testing.T, ctx context.Context, client otqpv1.QueryServiceClient, req *otqpv1.QueryRequest)
	}{
		{
			name: "Query",
			call: func(t *testing.T, ctx context.Context, client otqpv1.QueryServiceClient, req *otqpv1.QueryRequest) {
				t.Helper()

				_, err := client.Query(ctx, req)
				require.NoError(t, err)
			},
		},
		{
			name: "QueryStream",
			call: func(t *testing.T, ctx context.Context, client otqpv1.QueryServiceClient, req *otqpv1.QueryRequest) {
				t.Helper()

				stream, err := client.QueryStream(ctx, req)
				require.NoError(t, err)

				_, err = stream.Recv()
				require.NoError(t, err)
			},
		},
	}

	for _, invoker := range invokers {
		t.Run(invoker.name, func(t *testing.T) {
			t.Parallel()

			seen := make(chan *qdata.Query, 1)
			client := otqpv1.NewQueryServiceClient(startGRPC(t, seen))

			// gRPC lower-cases metadata keys; the acceptor must still surface them
			// so a case-insensitive lookup on subjectHeader finds the value.
			ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
				"x-scope-user", "alice",
				"x-scope-orgid", "acme",
			))

			invoker.call(t, ctx, client, &otqpv1.QueryRequest{Query: bodyHeaderQuery()})

			query := waitForQuery(t, seen)

			require.Contains(t, query.GetHeader(), "x-scope-user")
			assert.Equal(t, []string{"alice"}, query.GetHeader()["x-scope-user"].GetValues())
			require.Contains(t, query.GetHeader(), "x-scope-orgid")
			assert.Equal(t, []string{"acme"}, query.GetHeader()["x-scope-orgid"].GetValues())

			// Reserved gRPC/HTTP2 metadata must not pollute the query. content-type
			// is always sent by the gRPC transport, so its absence proves filtering.
			assert.NotContains(t, query.GetHeader(), "content-type")
			assert.NotContains(t, query.GetHeader(), "user-agent")
			invoker.call(t, context.Background(), client, &otqpv1.QueryRequest{Query: bodyHeaderQuery()})
			assert.Empty(t, waitForQuery(t, seen).GetHeader())
		})
	}
}

// TestGRPCMetadataOverridesBodyHeader confirms transport metadata authoritatively
// overrides a header the client also set in the request body, with no
// case-duplicate left behind for a case-insensitive lookup to pick between.
func TestGRPCMetadataOverridesBodyHeader(t *testing.T) {
	t.Parallel()

	seen := make(chan *qdata.Query, 1)
	client := otqpv1.NewQueryServiceClient(startGRPC(t, seen))

	// Body carries a canonical-cased value; metadata carries the lower-cased
	// transport value. Only the metadata value must survive.
	req := &otqpv1.QueryRequest{Query: &qdata.Query{
		Header: map[string]*qdata.HeaderValues{subjectHeader: {Values: []string{"from-body"}}},
	}}
	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-scope-user", "alice"))

	_, err := client.Query(ctx, req)
	require.NoError(t, err)

	query := waitForQuery(t, seen)

	// Exactly one entry matches "x-scope-user" case-insensitively, and it is the
	// metadata value.
	matches := 0

	for key, values := range query.GetHeader() {
		if key == "x-scope-user" || key == subjectHeader {
			matches++

			assert.Equal(t, []string{"alice"}, values.GetValues())
		}
	}

	assert.Equal(t, 1, matches, "expected a single x-scope-user entry, got header map %v", query.GetHeader())
}

// TestGRPCMetadataIsPerRPC guards the semantics the whole fix relies on: gRPC
// metadata is delivered per RPC (per HTTP/2 stream), not once per connection.
// Three calls reuse the SAME connection; the second still receives its own fresh
// value (not the first's cached one), and a call the client sends without
// metadata carries none. HPACK compresses repeated headers on the wire but the
// server always reconstructs the full per-stream set.
func TestGRPCMetadataIsPerRPC(t *testing.T) {
	t.Parallel()

	seen := make(chan *qdata.Query, 1)
	client := otqpv1.NewQueryServiceClient(startGRPC(t, seen))

	callUser := func(user string) []string {
		ctx := context.Background()
		if user != "" {
			ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("x-scope-user", user))
		}

		_, err := client.Query(ctx, &otqpv1.QueryRequest{Query: &qdata.Query{}})
		require.NoError(t, err)

		return waitForQuery(t, seen).GetHeader()["x-scope-user"].GetValues()
	}

	// All three RPCs share the one connection opened by startGRPC.
	assert.Equal(t, []string{"alice"}, callUser("alice"), "first RPC")
	assert.Equal(t, []string{"bob"}, callUser("bob"), "second RPC on the same connection is not the first's cached value")
	assert.Empty(t, callUser(""), "an RPC the client sends without metadata carries none")
}

// spoofedQueryJSON is the issue #65 exploit body: the client picks its own
// tenant.id and enforcement in the request message, next to a header an upstream
// gateway set to the tenant it actually authenticated.
const spoofedQueryJSON = `{"query":{` +
	`"metadata":{"tenant.id":"victim-corp"},` +
	`"enforcedMatchers":[{"name":"tenant","op":"MATCH_OP_EQUAL","value":"victim-corp"}],` +
	`"enforcedPredicates":[{"leaf":{"name":"tenant","op":"MATCH_OP_EQUAL","value":"victim-corp"}}]}}`

// TestHTTPStripsClientPipelineState is the end-to-end regression for issue #65
// on the OTQP/HTTP path: metadata and enforcement ride on the request message,
// so they must not survive the trust boundary. Before the fix the tenant
// processor read tenant.id straight out of the body and the header — the only
// thing an upstream authenticator controls — never got a say.
func TestHTTPStripsClientPipelineState(t *testing.T) {
	t.Parallel()

	seen := make(chan *qdata.Query, 1)
	url := startHTTP(t, seen)

	req, err := http.NewRequestWithContext(
		context.Background(), http.MethodPost, url, bytes.NewBufferString(spoofedQueryJSON))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Scope-OrgID", "acme")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)

	query := waitForQuery(t, seen)

	assert.Empty(t, query.GetMetadata(), "client-supplied metadata must not reach the pipeline")
	assert.Empty(t, query.GetEnforcedMatchers())
	assert.Empty(t, query.GetEnforcedPredicates())
	require.Contains(t, query.GetHeader(), "X-Scope-Orgid")
	assert.Equal(t, []string{"acme"}, query.GetHeader()["X-Scope-Orgid"].GetValues(),
		"the transport header is what a tenancy processor gets to resolve from")
}

// TestGRPCStripsClientPipelineState is the same regression on the gRPC path,
// where the sanitization must also run for an RPC that carries no metadata at
// all — that call still carries a request body.
func TestGRPCStripsClientPipelineState(t *testing.T) {
	t.Parallel()

	seen := make(chan *qdata.Query, 1)
	client := otqpv1.NewQueryServiceClient(startGRPC(t, seen))

	req := &otqpv1.QueryRequest{Query: &qdata.Query{
		Metadata: map[string]string{qdata.MetadataTenantID: "victim-corp"},
		EnforcedMatchers: []*qdata.LabelMatcher{
			{Name: "tenant", Op: qdata.MatchEqual, Value: "victim-corp"},
		},
	}}

	_, err := client.Query(context.Background(), req)
	require.NoError(t, err)

	query := waitForQuery(t, seen)

	assert.Empty(t, query.GetMetadata(), "an RPC without metadata is still sanitized")
	assert.Empty(t, query.GetEnforcedMatchers())
}

func TestHTTPDiscardsBodyHeaders(t *testing.T) {
	t.Parallel()

	seen := make(chan *qdata.Query, 1)
	url := startHTTP(t, seen)
	body := `{"query":{"header":{` +
		`"Authorization":{"values":["Bearer body-token"]},` +
		`"X-Scope-OrgID":{"values":["victim"]},"X-Scope-User":{"values":["admin"]}}}}`
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewBufferString(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")

	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)

	query := waitForQuery(t, seen)
	for _, key := range []string{"Authorization", "X-Scope-OrgID", subjectHeader} {
		assert.NotContains(t, query.GetHeader(), key)
	}
}

func bodyHeaderQuery() *qdata.Query {
	return &qdata.Query{Header: map[string]*qdata.HeaderValues{
		"Authorization": {Values: []string{"Bearer body-token"}},
		"X-Scope-OrgID": {Values: []string{"victim"}},
		subjectHeader:   {Values: []string{"admin"}},
	}}
}

func TestGRPCErrorClassification(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string
		code qerror.Code
		want codes.Code
	}{
		{name: "canceled", code: qerror.CodeCanceled, want: codes.Canceled},
		{name: "deadline", code: qerror.CodeDeadlineExceeded, want: codes.DeadlineExceeded},
		{name: "execution", code: qerror.CodeQueryExecution, want: codes.FailedPrecondition},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			handler := pipeline.HandlerFunc(func(context.Context, *qdata.Query) (*qdata.Result, error) {
				return nil, qerror.New(test.code, "upstream failure")
			})
			acc := otqpacceptor.New(otqpacceptor.Config{GRPCEndpoint: "127.0.0.1:0", HTTPEndpoint: ""}, handler)
			require.NoError(t, acc.Start(t.Context(), nil))
			t.Cleanup(func() { _ = acc.Shutdown(context.Background()) })

			conn, err := grpc.NewClient(acc.GRPCListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })

			_, err = otqpv1.NewQueryServiceClient(conn).Query(t.Context(), &otqpv1.QueryRequest{Query: &qdata.Query{}})
			assert.Equal(t, test.want, status.Code(err))
		})
	}
}

func TestGRPCShutdownDrainsOrStopsRPC(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		timeout time.Duration
		drain   bool
	}{
		{name: "RPC completes", timeout: 2 * time.Second, drain: true},
		{name: "deadline expires", timeout: 50 * time.Millisecond, drain: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			acceptor, release, rpc := startPendingRPC(t)

			shutdownCtx, cancelShutdown := context.WithTimeout(t.Context(), test.timeout)
			defer cancelShutdown()

			done := make(chan error, 1)

			go func() { done <- acceptor.Shutdown(shutdownCtx) }()

			if test.drain {
				close(release)
			}

			err := waitForRPCOutcome(t, done, "shutdown blocked on the RPC")
			if test.drain {
				require.NoError(t, err)
				require.NoError(t, waitForRPCOutcome(t, rpc, "RPC did not finish"))

				return
			}

			require.ErrorIs(t, err, context.DeadlineExceeded)
			err = waitForRPCOutcome(t, rpc, "server did not cancel the in-flight RPC")
			require.Error(t, err)
			assert.NotEqual(t, codes.DeadlineExceeded, status.Code(err), "server stops before client deadline")
		})
	}
}

func startPendingRPC(t *testing.T) (*otqpacceptor.Acceptor, chan<- struct{}, <-chan error) {
	t.Helper()

	started := make(chan struct{})
	release := make(chan struct{})
	acceptor := otqpacceptor.New(otqpacceptor.Config{GRPCEndpoint: "127.0.0.1:0", HTTPEndpoint: ""},
		pipeline.HandlerFunc(func(ctx context.Context, _ *qdata.Query) (*qdata.Result, error) {
			close(started)

			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return &qdata.Result{}, nil
			}
		}))
	require.NoError(t, acceptor.Start(t.Context(), nil))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_ = acceptor.Shutdown(ctx)
	})

	conn, err := grpc.NewClient(acceptor.GRPCListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)

	rpc := make(chan error, 1)

	go func() {
		_, callErr := otqpv1.NewQueryServiceClient(conn).Query(ctx, &otqpv1.QueryRequest{Query: &qdata.Query{}})
		rpc <- callErr
	}()

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("RPC did not start")
	}

	return acceptor, release, rpc
}

func waitForRPCOutcome(t *testing.T, done <-chan error, message string) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal(message)

		return nil
	}
}

func TestDualTransportBindRollback(t *testing.T) {
	t.Parallel()

	var config net.ListenConfig

	listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	// Binding both transports to the same port forces the second bind to fail.
	instance := otqpacceptor.New(otqpacceptor.Config{GRPCEndpoint: address, HTTPEndpoint: address}, nil)
	err = instance.Start(t.Context(), nil)
	require.ErrorContains(t, err, "listen http")
	require.Empty(t, instance.GRPCListenAddr())
	require.Empty(t, instance.HTTPListenAddr())
	probe, err := config.Listen(t.Context(), "tcp", address)
	require.NoError(t, err)
	require.NoError(t, probe.Close())
	require.NoError(t, instance.Shutdown(t.Context()))
}
