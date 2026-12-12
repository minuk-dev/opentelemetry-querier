//go:build integration

package querier //nolint:testpackage // Inject a failed Redis dial into the service quota.

import (
	"context"
	"crypto/rand"
	"net"
	"os"

	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// Register cleanup before any later assertion can interrupt the test.
// A restart can close its old client early without closing it twice.
func trackQuota(t *testing.T, replica *sharedQuota) func() {
	t.Helper()

	closeClient := sync.OnceFunc(func() {
		err := replica.client.Close()
		if err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	})
	t.Cleanup(closeClient)

	return closeClient
}

func TestSharedQuotaAcrossReplicas(t *testing.T) {
	t.Parallel()

	cfg := quotaFixtureConfig(t)
	t.Run("dependency outage", func(t *testing.T) { t.Parallel(); verifyQuotaRecovery(t, cfg) })

	first, err := newSharedQuota(cfg)
	require.NoError(t, err)
	stopFirst := trackQuota(t, first)
	second, err := newSharedQuota(cfg)
	require.NoError(t, err)
	trackQuota(t, second)
	ctx := qdata.WithIdentity(t.Context(), qdata.Identity{Groups: nil, Roles: nil, Scopes: nil,
		Authority: "test", Principal: "alice", Tenant: "a"})

	var (
		admitted atomic.Int64
		requests sync.WaitGroup
	)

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
	stopFirst()

	restarted, err := newSharedQuota(cfg)
	require.NoError(t, err)
	trackQuota(t, restarted)
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(restarted.admit(ctx)))
	other := qdata.WithIdentity(t.Context(), qdata.Identity{Groups: nil, Roles: nil, Scopes: nil,
		Authority: "test", Principal: "bob", Tenant: "b"})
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
	trackQuota(t, replica)

	var identity qdata.Identity

	identity.Tenant = "blue"
	ctx := qdata.WithIdentity(t.Context(), identity)
	peerBackend := new(quotaBackend)
	peer := pipeline.New("metrics/peer", nil, peerBackend)
	peer.AdmitQuota = replica.admit
	_, err = peer.Handle(ctx, new(qdata.Query))
	require.NoError(t, err)
	require.Equal(t, 1, peerBackend.calls)

	recovering, reconnect := disconnectedQuota(t, replica)
	backend := new(quotaBackend)
	pipe := pipeline.New("metrics", nil, backend)
	pipe.AdmitQuota = recovering.admit

	timeout, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	_, err = pipe.Handle(timeout, new(qdata.Query))
	require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(err))
	require.NoError(t, timeout.Err())
	require.Zero(t, backend.calls)
	reconnect()

	_, err = pipe.Handle(ctx, new(qdata.Query))
	require.NoError(t, err)
	_, err = pipe.Handle(ctx, new(qdata.Query))
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))
	require.Equal(t, 1, backend.calls)

	_, err = peer.Handle(ctx, new(qdata.Query))
	require.Equal(t, qerror.CodeResourceExhausted, qerror.CodeOf(err))
	require.Equal(t, 1, peerBackend.calls)
}

func disconnectedQuota(t *testing.T, replica *sharedQuota) (*sharedQuota, func()) {
	t.Helper()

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
	recovering := &sharedQuota{cfg: replica.cfg, client: redis.NewClient(&options)}
	trackQuota(t, recovering)

	return recovering, func() { offline.Store(false) }
}

func quotaFixtureConfig(t *testing.T) SharedQuotaConfig {
	t.Helper()

	endpoint := os.Getenv("QUERIER_TEST_REDIS_URL")
	if endpoint == "" {
		t.Skip("set QUERIER_TEST_REDIS_URL to an isolated Redis")
	}

	file, err := os.CreateTemp(t.TempDir(), "redis-url")
	require.NoError(t, err)

	_, writeErr := file.WriteString(endpoint)
	require.NoError(t, file.Close())
	require.NoError(t, writeErr)

	return SharedQuotaConfig{RedisURLFile: file.Name(), Namespace: rand.Text(), Timeout: time.Second,
		Tenant: QuotaBucket{Rate: 0.001, Burst: 3}, Deployment: QuotaBucket{Rate: 0.001, Burst: 4}}
}
