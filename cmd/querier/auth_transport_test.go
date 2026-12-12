package main

import (
	"bytes"
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/acceptor"
	"github.com/minuk-dev/opentelemetry-querier/acceptor/otqpacceptor"
	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/component/extension"
	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	otqp "github.com/minuk-dev/opentelemetry-querier/gen/otqp/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	authUser   = "alice"
	authTenant = "team"
)

type authBackend struct {
	dispatcher.Base

	calls atomic.Int32
	last  atomic.Pointer[qdata.Query]
	seen  atomic.Pointer[qdata.Identity]
}

func (b *authBackend) Dispatch(ctx context.Context, query *qdata.Query) (*qdata.Result, error) {
	id, verified := qdata.IdentityFromContext(ctx)

	b.calls.Add(1)
	b.last.Store(query)

	if verified && id.Authority != "" && id.Tenant == qdata.TenantID(query) {
		b.seen.Store(&id)
	}

	return new(qdata.Result), nil
}

type authTransport struct {
	verifyQuery func(*testing.T, *qdata.Query)
	backend     *authBackend
	handler     pipeline.HandlerFunc
	endpoint    string
	client      otqp.QueryServiceClient
}

func checkAuthErr(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Fatal(err)
	}
}

// Match the service startup order. A failed Start may still need cleanup.
func startAuthComponent(t *testing.T, target component.Component) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()

		err := target.Shutdown(ctx)
		if err != nil {
			t.Errorf("shutdown %T: %v", target, err)
		}
	})
	checkAuthErr(t, target.Start(t.Context(), nil))
}

func startAuthTransport(t *testing.T, factory extension.Factory, cfg component.Config,
	procs ...processor.Processor) *authTransport {
	t.Helper()

	var settings component.Settings

	factories, err := components()
	checkAuthErr(t, err)

	registered := factories.Extensions[factory.Type()]
	if registered == nil {
		t.Fatalf("authenticator %q missing from distribution", factory.Type())
	}

	ext, err := registered.CreateExtension(t.Context(), settings, cfg)
	checkAuthErr(t, err)
	startAuthComponent(t, ext)

	verifier, ok := ext.(acceptor.ServerAuthenticator)
	if !ok {
		t.Fatal("expected authenticator")
	}

	backend := new(authBackend)
	pipe := pipeline.New("metrics", procs, backend)
	startAuthComponent(t, pipe)

	handler := pipe.ObserveIngress(acceptor.WithAuthentication(pipe, verifier, "", 5*time.Second))

	const addr = "127.0.0.1:0"

	server := otqpacceptor.New(otqpacceptor.Config{HTTPEndpoint: addr, GRPCEndpoint: addr}, handler)
	startAuthComponent(t, server)

	conn, err := grpc.NewClient(server.GRPCListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	checkAuthErr(t, err)
	t.Cleanup(func() { checkAuthErr(t, conn.Close()) })

	return &authTransport{verifyQuery: nil, backend: backend, handler: handler, client: otqp.NewQueryServiceClient(conn),
		endpoint: "http://" + server.HTTPListenAddr() + otqpacceptor.HTTPQueryPath}
}

func (a *authTransport) check(t *testing.T, headers http.Header, want int, code codes.Code) http.Header {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	query := &qdata.Query{Signal: qdata.SignalMetrics, Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil))}
	qdata.SetTenantID(query, "untrusted")
	qdata.SetMetadata(query, "authz.subject", "untrusted")
	query.Header = map[string]*qdata.HeaderValues{"X-Querier-Group": {Values: []string{"untrusted"}}}
	payload := &otqp.QueryRequest{Query: query}
	data, err := proto.Marshal(payload)
	checkAuthErr(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.endpoint, bytes.NewReader(data))
	checkAuthErr(t, err)

	req.Header = headers.Clone()
	req.Header.Set("Content-Type", "application/x-protobuf")

	before := a.backend.calls.Load()
	response, err := http.DefaultClient.Do(req)
	checkAuthErr(t, err)

	defer func() { checkAuthErr(t, response.Body.Close()) }()

	if response.StatusCode != want {
		t.Fatalf("HTTP status %d, want %d", response.StatusCode, want)
	}

	a.checkCalls(t, before, want == http.StatusOK)
	before = a.backend.calls.Load()

	md := metadata.MD{}
	for key, values := range headers {
		md.Set(key, values...)
	}

	_, err = a.client.Query(metadata.NewOutgoingContext(ctx, md), payload)
	if status.Code(err) != code {
		t.Fatalf("gRPC status %v, want %v", status.Code(err), code)
	}

	a.checkCalls(t, before, code == codes.OK)

	return response.Header
}

func (a *authTransport) checkCalls(t *testing.T, before int32, allow bool) {
	t.Helper()

	if allow {
		before++

		if a.verifyQuery != nil {
			a.verifyQuery(t, a.backend.last.Load())
		}

		id := a.backend.seen.Swap(nil)
		if id == nil || id.Principal != authUser || id.Tenant != authTenant {
			t.Fatal("wrong verified identity or tenant")
		}
	}

	if a.backend.calls.Load() != before {
		t.Fatal("unexpected backend call count")
	}
}
