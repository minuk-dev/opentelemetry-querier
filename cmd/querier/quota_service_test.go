//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/acceptor"
	"github.com/minuk-dev/opentelemetry-querier/acceptor/otqpacceptor"
	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	otqp "github.com/minuk-dev/opentelemetry-querier/gen/otqp/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/querier"
	"google.golang.org/protobuf/proto"
)

const quotaConfig = `
extensions:
  gatewayauth/edge:
    authority: gateway
    secret_file: %q
acceptors:
  otqp:
    http_endpoint: 127.0.0.1:0
    grpc_endpoint: 127.0.0.1:0
    auth:
      authenticator: gatewayauth/edge
dispatchers:
  recorded: {}
service:
  extensions: [gatewayauth/edge]
  shared_quota:
    redis_url_file: %q
    namespace: %q
    timeout: 300ms
    tenant: {rate: %[4]s, burst: 2}
    deployment: {rate: %[4]s, burst: 5}
  pipelines:
    metrics:
      query_timeout: 3s
      acceptors: [otqp]
      dispatchers: [recorded]
`

type quotaFixture struct {
	path, secret string
	payload      []byte
	backend      *authBackend
}

func newQuotaFixture(t *testing.T, endpoint, rate string) *quotaFixture {
	t.Helper()
	dir := t.TempDir()
	write := func(name, data string) string {
		path := filepath.Join(dir, name)
		checkAuthErr(t, os.WriteFile(path, []byte(data), 0600))

		return path
	}
	secret := rand.Text() + rand.Text()
	config := fmt.Sprintf(quotaConfig, write("gateway", secret), write("redis", endpoint), rand.Text(), rate)
	query := &qdata.Query{Signal: qdata.SignalMetrics, Plan: qdata.Plan(qdata.SelectNode(qdata.SignalMetrics, nil))}
	qdata.SetTenantID(query, "untrusted")
	payload, err := proto.Marshal(&otqp.QueryRequest{Query: query})
	checkAuthErr(t, err)

	return &quotaFixture{path: write("service.yaml", config), secret: secret, payload: payload, backend: new(authBackend)}
}

type quotaReplica struct {
	*quotaFixture

	endpoint string
	stop     func()
}

func (f *quotaFixture) start(t *testing.T) quotaReplica {
	t.Helper()

	cfg, err := querier.LoadConfig(f.path)
	checkAuthErr(t, err)
	factories, err := components()
	checkAuthErr(t, err)

	typ := component.MustNewType("recorded")
	factories.Dispatchers[typ] = dispatcher.NewFactory(typ, func() component.Config { return new(struct{}) },
		func(context.Context, component.Settings, component.Config) (dispatcher.Dispatcher, error) {
			return f.backend, nil
		})

	var server *otqpacceptor.Acceptor

	otqpType := component.MustNewType("otqp")
	factory := factories.Acceptors[otqpType]
	factories.Acceptors[otqpType] = acceptor.NewFactory(otqpType, factory.CreateDefaultConfig,
		func(ctx context.Context, set component.Settings, conf component.Config,
			next pipeline.Handler) (acceptor.Acceptor, error) {
			instance, err := factory.CreateAcceptor(ctx, set, conf, next)
			if err != nil {
				return nil, fmt.Errorf("OTQP: %w", err)
			}

			server, _ = instance.(*otqpacceptor.Acceptor)

			return instance, nil
		})
	svc, err := querier.Build(factories, cfg, buildInfo)
	checkAuthErr(t, err)

	stop := sync.OnceFunc(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		checkAuthErr(t, svc.Shutdown(ctx))
	})
	t.Cleanup(stop)
	checkAuthErr(t, svc.Start(t.Context()))

	if server == nil {
		t.Fatal("missing OTQP server")
	}

	return quotaReplica{quotaFixture: f,
		endpoint: "http://" + server.HTTPListenAddr() + otqpacceptor.HTTPQueryPath, stop: stop}
}

func (r quotaReplica) request(t *testing.T, tenant string) int {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, bytes.NewReader(r.payload))
	if err != nil {
		t.Error(err)

		return 0
	}

	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Querier-Gateway-Secret", r.secret)
	req.Header.Set("X-Querier-Principal", authUser)
	req.Header.Set("X-Querier-Allowed-Tenant", tenant)

	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Error(err)

		return 0
	}

	err = response.Body.Close()
	if err != nil {
		t.Error(err)
	}

	return response.StatusCode
}

func (r quotaReplica) check(t *testing.T, tenant string, want int) {
	t.Helper()

	calls := r.backend.calls.Load()
	if want == http.StatusOK {
		calls++
	}

	got := r.request(t, tenant)
	if want == http.StatusOK {
		identity := r.backend.seen.Load()
		if identity == nil || identity.Tenant != tenant || identity.Principal != authUser {
			t.Fatal("wrong verified identity")
		}
	}

	if got != want || calls != r.backend.calls.Load() {
		t.Fatalf("tenant %s: status %d, storage calls %d, want %d and %d", tenant, got, r.backend.calls.Load(), want, calls)
	}
}

func TestSharedQuotaServices(t *testing.T) {
	t.Parallel()
	proxy, endpoint := proxyQuotaStore(t)
	fixture := newQuotaFixture(t, endpoint, "0.001")
	first, second := fixture.start(t), fixture.start(t)
	verifyConcurrentQuota(t, first, second)

	if first.backend.calls.Load() != 4 {
		t.Fatal("expected exactly four storage calls")
	}

	first.stop()
	first = fixture.start(t)
	first.check(t, "a", http.StatusTooManyRequests)
	proxy.setOffline(true)
	first.check(t, "c", http.StatusBadGateway)
	second.check(t, "c", http.StatusBadGateway)
	proxy.setOffline(false)
	second.check(t, "b", http.StatusTooManyRequests)
	first.check(t, "c", http.StatusOK)
	second.check(t, "d", http.StatusTooManyRequests)
}

func verifyConcurrentQuota(t *testing.T, first, second quotaReplica) {
	t.Helper()

	var workers sync.WaitGroup

	start := make(chan struct{})
	accepted := make(chan string, 16)

	for _, tenant := range []string{"a", "b"} {
		for _, replica := range []quotaReplica{first, second} {
			for range 4 {
				workers.Go(func() {
					<-start

					switch status := replica.request(t, tenant); status {
					case http.StatusOK:
						accepted <- tenant
					case http.StatusTooManyRequests:
					default:
						t.Errorf("unexpected HTTP status %d", status)
					}
				})
			}
		}
	}

	close(start)
	workers.Wait()
	close(accepted)

	counts := map[string]int{}
	for tenant := range accepted {
		counts[tenant]++
	}

	if counts["a"] != 2 || counts["b"] != 2 {
		t.Fatalf("admissions %v, storage calls %d", counts, first.backend.calls.Load())
	}
}

func TestSharedQuotaRefill(t *testing.T) {
	t.Parallel()
	_, endpoint := proxyQuotaStore(t)
	fixture := newQuotaFixture(t, endpoint, "0.5")
	first, second := fixture.start(t), fixture.start(t)
	first.check(t, "a", http.StatusOK)
	first.check(t, "a", http.StatusOK)
	second.check(t, "a", http.StatusTooManyRequests)
	time.Sleep(2100 * time.Millisecond)
	second.check(t, "a", http.StatusOK)
	first.check(t, "a", http.StatusTooManyRequests)
}
