package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/acceptor"
	"github.com/minuk-dev/opentelemetry-querier/acceptor/otqpacceptor"
	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/component/extension"
	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	otqp "github.com/minuk-dev/opentelemetry-querier/gen/otqp/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/querier"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
)

func authYAML(t *testing.T) (*querier.Config, http.Header) {
	t.Helper()
	dir := t.TempDir()
	key := rand.Text() + rand.Text()
	file := filepath.Join(dir, "gateway.secret")
	checkAuthErr(t, os.WriteFile(file, []byte(key), 0600))

	cfg, err := querier.LoadConfig("testdata/auth.yaml")
	checkAuthErr(t, err)

	cfg.Extensions["gatewayauth/edge"]["secret_file"] = file

	return cfg, http.Header{"X-Querier-Principal": {authUser}, "X-Querier-Allowed-Tenant": {authTenant, "other"},
		"X-Querier-Gateway-Secret": {key}, "X-Team": {authTenant}, "X-Scope-Orgid": {"other"}}
}

// Observe the addresses assigned by the OS without changing service wiring.
type observedOTQP struct {
	acceptor.Factory

	servers map[string]*otqpacceptor.Acceptor
}

func (f observedOTQP) CreateAcceptor(ctx context.Context, set component.Settings, cfg component.Config,
	next pipeline.Handler) (acceptor.Acceptor, error) {
	instance, err := f.Factory.CreateAcceptor(ctx, set, cfg, next)
	if err != nil {
		return nil, fmt.Errorf("build OTQP: %w", err)
	}

	server, ok := instance.(*otqpacceptor.Acceptor)
	if ok {
		f.servers[set.ID.Name()] = server
	}

	return instance, nil
}

func authRegistry(t *testing.T, backend *authBackend) (querier.Factories, map[string]*otqpacceptor.Acceptor) {
	t.Helper()

	factories, err := components()
	checkAuthErr(t, err)

	servers := make(map[string]*otqpacceptor.Acceptor)
	typ := component.MustNewType("otqp")
	factories.Acceptors[typ] = observedOTQP{Factory: factories.Acceptors[typ], servers: servers}
	capture := component.MustNewType("capture")
	factories.Dispatchers[capture] = dispatcher.NewFactory(capture, func() component.Config { return new(struct{}) },
		func(context.Context, component.Settings, component.Config) (dispatcher.Dispatcher, error) {
			return backend, nil
		})

	return factories, servers
}

func startYAMLService(t *testing.T, factories querier.Factories, cfg *querier.Config) func() {
	t.Helper()

	svc, err := querier.Build(factories, cfg, buildInfo)
	checkAuthErr(t, err)

	stop := sync.OnceFunc(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		checkAuthErr(t, svc.Shutdown(ctx))
	})
	t.Cleanup(stop)
	checkAuthErr(t, svc.Start(t.Context()))

	return stop
}

func yamlTransport(t *testing.T, server *otqpacceptor.Acceptor, backend *authBackend) *authTransport {
	t.Helper()

	if server == nil {
		t.Fatal("OTQP listener missing")
	}

	conn, err := grpc.NewClient(server.GRPCListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	checkAuthErr(t, err)
	t.Cleanup(func() { checkAuthErr(t, conn.Close()) })

	return &authTransport{backend: backend, handler: nil, client: otqp.NewQueryServiceClient(conn),
		endpoint: "http://" + server.HTTPListenAddr() + otqpacceptor.HTTPQueryPath,
		verifyQuery: func(t *testing.T, query *qdata.Query) {
			t.Helper()
			checkRegion(t, query.GetPlan().GetRoot())
		}}
}

func TestAuthYAML(t *testing.T) {
	t.Parallel()
	cfg, headers := authYAML(t)
	backend := new(authBackend)
	factories, servers := authRegistry(t, backend)
	stop := startYAMLService(t, factories, cfg)
	public := yamlTransport(t, servers["public"], backend)
	private := yamlTransport(t, servers["private"], backend)
	public.check(t, headers, http.StatusOK, codes.OK)
	private.check(t, headers, http.StatusForbidden, codes.PermissionDenied)
	public.check(t, headers, http.StatusOK, codes.OK)
	headers.Set("X-Team", "outside")
	public.check(t, headers, http.StatusForbidden, codes.PermissionDenied)

	addresses := make([]string, 0, 2*len(servers))
	for _, server := range servers {
		addresses = append(addresses, server.HTTPListenAddr(), server.GRPCListenAddr())
	}

	stop()

	var dialer net.Dialer

	dialer.Timeout = time.Second
	for _, addr := range addresses {
		conn, err := dialer.DialContext(t.Context(), "tcp", addr)
		if err == nil {
			checkAuthErr(t, conn.Close())
			t.Fatal("listener still accepting connections")
		}
	}
}

func TestAuthYAMLRequiresExtension(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"missing", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			cfg, _ := authYAML(t)
			if mode == "missing" {
				delete(cfg.Extensions, "gatewayauth/edge")
			} else {
				cfg.Service.Extensions = nil
			}

			factories, _ := authRegistry(t, new(authBackend))

			_, err := querier.Build(factories, cfg, buildInfo)
			if err == nil || !strings.Contains(err.Error(), "gatewayauth/edge") {
				t.Fatalf("expected invalid extension reference, got %v", err)
			}
		})
	}
}

func TestAuthYAMLDeadline(t *testing.T) {
	t.Parallel()
	cfg, headers := authYAML(t)
	backend := new(authBackend)
	factories, servers := authRegistry(t, backend)
	typ := component.MustNewType("gatewayauth")
	factory := factories.Extensions[typ]
	factories.Extensions[typ] = extension.NewFactory(typ, factory.CreateDefaultConfig,
		func(context.Context, component.Settings, component.Config) (extension.Extension, error) {
			return acceptor.AuthenticatorFunc(func(ctx context.Context, _ http.Header) (acceptor.Principal, error) {
				deadline, ok := ctx.Deadline()
				if !ok || time.Until(deadline) > 100*time.Millisecond {
					t.Error("configured authentication deadline missing")

					return acceptor.Principal{}, context.DeadlineExceeded
				}

				<-ctx.Done()

				return acceptor.Principal{}, ctx.Err()
			}), nil
		})
	startYAMLService(t, factories, cfg)
	yamlTransport(t, servers["private"], backend).check(t, headers, http.StatusGatewayTimeout, codes.DeadlineExceeded)
}
