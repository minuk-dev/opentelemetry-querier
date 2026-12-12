//go:build integration

package querier

import (
	"context"
	"crypto/rand"
	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/redis/go-redis/v9"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestSharedQuotaAcrossReplicas(t *testing.T) {
	endpoint := os.Getenv("QUERIER_TEST_REDIS_URL")
	if endpoint == "" {
		t.Skip("set QUERIER_TEST_REDIS_URL to an isolated Redis")
	}
	file := filepath.Join(t.TempDir(), "redis-url")
	require.NoError(t, os.WriteFile(file, []byte(endpoint), 0600))
	cfg := SharedQuotaConfig{RedisURLFile: file, Namespace: rand.Text(), Timeout: time.Second,
		Tenant: QuotaBucket{Rate: 0.001, Burst: 3}, Deployment: QuotaBucket{Rate: 0.001, Burst: 4}}
	t.Run("dependency outage", func(t *testing.T) { verifyQuotaRecovery(t, cfg) })
	first, err := newSharedQuota(cfg)
	require.NoError(t, err)
	second, err := newSharedQuota(cfg)
	require.NoError(t, err)
	defer second.client.Close()
	ctx := qdata.WithIdentity(t.Context(), qdata.Identity{Authority: "test", Principal: "alice", Tenant: "a"})
	var admitted atomic.Int64
	var requests sync.WaitGroup
	for i := range 20 {
		replica := first
		if i%2 == 0 {
			replica = second
		}
		requests.Go(func() {
			err := replica.admit(ctx)
			if err == nil {
				admitted.Add(1)
			} else if qerror.CodeOf(err) != qerror.CodeResourceExhausted {
				t.Errorf("admission: %v", err)
			}
		})
	}
	requests.Wait()
	require.EqualValues(t, 3, admitted.Load())
	require.NoError(t, first.client.Close())
	restarted, err := newSharedQuota(cfg)
	require.NoError(t, err)
	defer restarted.client.Close()
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(restarted.admit(ctx)))
	other := qdata.WithIdentity(t.Context(), qdata.Identity{Authority: "test", Principal: "bob", Tenant: "b"})
	require.NoError(t, restarted.admit(other))
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(second.admit(other)))
}

type quotaBackend struct {
	dispatcher.Base
	calls int
}

func (b *quotaBackend) Dispatch(context.Context, *qdata.Query) (*qdata.Result, error) {
	b.calls++
	return new(qdata.Result), nil
}

func verifyQuotaRecovery(t *testing.T, cfg SharedQuotaConfig) {
	t.Helper()
	cfg.Namespace = rand.Text()
	cfg.Tenant.Burst = 2
	cfg.Timeout = 250 * time.Millisecond
	replica, err := newSharedQuota(cfg)
	require.NoError(t, err)
	defer replica.client.Close()
	var identity qdata.Identity
	identity.Tenant = "blue"
	ctx := qdata.WithIdentity(t.Context(), identity)
	require.NoError(t, replica.admit(ctx))
	options := *replica.client.Options()
	dial := options.Dialer
	var offline atomic.Bool
	offline.Store(true)
	options.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if offline.Load() {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return dial(ctx, network, addr)
	}
	options.MaxRetries = -1
	recovering := &sharedQuota{cfg: cfg, client: redis.NewClient(&options)}
	defer recovering.client.Close()
	backend := new(quotaBackend)
	pipe := pipeline.New("metrics", nil, backend)
	pipe.AdmitQuota = recovering.admit
	timeout, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err = pipe.Handle(timeout, new(qdata.Query))
	require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
	require.NoError(t, timeout.Err())
	require.Zero(t, backend.calls)
	offline.Store(false)
	_, err = pipe.Handle(ctx, new(qdata.Query))
	require.NoError(t, err)
	_, err = pipe.Handle(ctx, new(qdata.Query))
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))
	require.Equal(t, 1, backend.calls)
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(replica.admit(ctx)))
}
