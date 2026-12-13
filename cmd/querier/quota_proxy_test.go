//go:build integration

package main

import (
	"context"
	"io"
	"net"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"
)

// Break only this test's connections. Other tests can use the same Redis.
type quotaProxy struct {
	mu      sync.Mutex
	offline bool
	clients map[net.Conn]struct{}
}

func (p *quotaProxy) setOffline(offline bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.offline = offline
	if offline {
		for client := range p.clients {
			_ = client.Close()
		}
	}
}

func (p *quotaProxy) relay(ctx context.Context, client net.Conn, addr string) {
	defer func() { _ = client.Close() }()

	p.mu.Lock()
	if p.offline {
		p.mu.Unlock()

		return
	}

	p.clients[client] = struct{}{}
	p.mu.Unlock()

	defer func() { p.mu.Lock(); delete(p.clients, client); p.mu.Unlock() }()

	var dialer net.Dialer

	dialer.Timeout = time.Second

	store, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return
	}

	done := make(chan struct{})

	go func() {
		defer close(done)

		_, _ = io.Copy(client, store)
		_ = client.Close()
	}()

	_, _ = io.Copy(store, client)
	_ = store.Close()

	<-done
}

func proxyQuotaStore(t *testing.T) (*quotaProxy, string) {
	t.Helper()

	raw := os.Getenv("QUERIER_TEST_REDIS_URL")
	if raw == "" {
		t.Skip("set QUERIER_TEST_REDIS_URL to an isolated Redis")
	}

	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Scheme != "redis" || endpoint.Host == "" {
		t.Fatal("expected a Redis TCP test endpoint")
	}

	var config net.ListenConfig

	listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	checkAuthErr(t, err)

	proxy := &quotaProxy{clients: make(map[net.Conn]struct{}), offline: false, mu: sync.Mutex{}}
	upstream := endpoint.Host
	endpoint.Host = listener.Addr().String()

	var workers sync.WaitGroup
	workers.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}

			workers.Go(func() { proxy.relay(t.Context(), client, upstream) })
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()

		proxy.setOffline(true)
		workers.Wait()
	})

	return proxy, endpoint.String()
}
