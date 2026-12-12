package jwtauthextension //nolint:testpackage // Exercises the internal JWT verifier and its claims mapping.

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestJWTAuthenticator(t *testing.T) {
	t.Parallel()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	publicKey := pem.EncodeToMemory(&pem.Block{
		Type: "RSA PUBLIC KEY", Headers: nil, Bytes: x509.MarshalPKCS1PublicKey(&key.PublicKey),
	})
	file := filepath.Join(t.TempDir(), "public.pem")
	require.NoError(t, os.WriteFile(file, publicKey, 0600))
	auth, err := jwtAuthenticator(Config{
		Issuer: "issuer", Audience: "querier", Algorithms: []string{"RS256"}, PublicKeyFile: file, JWKSURL: "",
		TenantClaim: "tenant", GroupClaim: "groups", RoleClaim: "",
	})
	require.NoError(t, err)

	now := time.Now()

	for _, scenario := range []struct {
		name   string
		update func(jwt.MapClaims)
		allow  bool
	}{
		{"valid", func(jwt.MapClaims) {}, true},
		{"wrong audience", func(claims jwt.MapClaims) { claims["aud"] = "other" }, false},
		{"wrong issuer", func(claims jwt.MapClaims) { claims["iss"] = "other" }, false},
		{"expired", func(claims jwt.MapClaims) { claims["exp"] = now.Add(-time.Minute).Unix() }, false},
		{"not yet valid", func(claims jwt.MapClaims) { claims["nbf"] = now.Add(time.Minute).Unix() }, false},
		{"malformed group", func(claims jwt.MapClaims) { claims["groups"] = 12 }, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			claims := jwt.MapClaims{
				"iss": "issuer", "aud": "querier", "sub": "alice", "exp": now.Add(time.Minute).Unix(),
				"tenant": "team-a", "groups": []string{"readers"},
			}
			scenario.update(claims)
			token, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(key)
			require.NoError(t, err)

			query := http.Header{"Authorization": {"Bearer " + token}}

			principal, err := auth.Authenticate(t.Context(), query)
			if !scenario.allow {
				require.Error(t, err)
				require.Equal(t, qerror.CodeUnauthenticated, qerror.CodeOf(err))

				return
			}

			require.NoError(t, err)
			require.Equal(t, "alice", principal.Principal)
			require.Equal(t, []string{"team-a"}, principal.Tenants)
			require.Equal(t, []string{"readers"}, principal.Groups)
		})
	}
}

func TestJWKSRefresh(t *testing.T) {
	t.Parallel()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	modulus := base64.RawURLEncoding.EncodeToString(key.N.Bytes())

	var requests atomic.Int32

	started, release := make(chan struct{}), make(chan struct{})

	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		generation := requests.Add(1)
		if generation == 1 {
			close(started)

			select {
			case <-release:
			case <-request.Context().Done():
				return
			}
		}

		_, _ = fmt.Fprintf(writer, `{"keys":[{"kty":"RSA","kid":"%d","n":"%s","e":"AQAB"}]}`, generation, modulus)
	}))
	defer server.Close()

	now := time.Now()
	cache := new(jwksCache)
	cache.url, cache.client, cache.now = server.URL, server.Client(), func() time.Time { return now }
	token := jwt.New(jwt.SigningMethodRS256)
	token.Header["kid"] = "1"
	checkConcurrentRefresh(t, cache, token, started, release)

	_, err = cache.lookup(t.Context(), token)
	require.NoError(t, err)

	token.Header["kid"] = "2"
	_, err = cache.lookup(t.Context(), token)
	require.Error(t, err)
	require.EqualValues(t, 1, requests.Load())

	now = now.Add(jwksRefreshInterval)
	_, err = cache.lookup(t.Context(), token)
	require.NoError(t, err)

	token.Header["kid"] = "1"
	_, err = cache.lookup(t.Context(), token)
	require.Error(t, err)
	require.EqualValues(t, 2, requests.Load())
}

func checkConcurrentRefresh(
	t *testing.T, cache *jwksCache, token *jwt.Token, started <-chan struct{}, release chan<- struct{},
) {
	t.Helper()

	owner, stopOwner := context.WithCancel(t.Context())
	defer stopOwner()

	first := make(chan error, 1)

	go func() {
		_, err := cache.lookup(owner, token)
		first <- err
	}()

	select {
	case <-started:
	case err := <-first:
		t.Fatalf("refresh did not reach JWKS server: %v", err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := cache.lookup(canceled, token)

	stopOwner()

	ownerErr := <-first

	close(release)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, ownerErr, context.Canceled)
	_, err = cache.lookup(t.Context(), token)
	require.NoError(t, err)
}

func TestJWKSFailedRefreshBackoff(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32

	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	cache := new(jwksCache)
	cache.url, cache.client, cache.now = server.URL, server.Client(), time.Now
	token := jwt.New(jwt.SigningMethodRS256)
	token.Header["kid"] = "key"
	abandoned, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := cache.lookup(abandoned, token)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, cache.refreshAfter.IsZero())
	_, err = cache.lookup(t.Context(), token)
	require.ErrorIs(t, err, errJWKSRequest)
	_, err = cache.lookup(t.Context(), token)
	require.ErrorIs(t, err, errJWTKeyUnavailable)
	require.EqualValues(t, 1, calls.Load())
}

func TestShutdownCancelsSharedRefresh(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		close(started)
		<-req.Context().Done()
	}))
	t.Cleanup(server.Close)

	cache := new(jwksCache)
	cache.client = server.Client()
	cache.url = server.URL
	cache.now = time.Now
	token := jwt.New(jwt.SigningMethodRS256)
	token.Header["kid"] = "first"
	done := make(chan error, 1)

	go func() {
		_, err := cache.lookup(t.Context(), token)
		done <- err
	}()

	<-started

	verifier := new(Server)
	verifier.cache = cache
	require.NoError(t, verifier.Shutdown(t.Context()))
	require.Error(t, <-done)
	_, err := cache.lookup(t.Context(), token)
	require.ErrorIs(t, err, errJWTKeyUnavailable)
	require.NoError(t, verifier.Shutdown(t.Context()))
}
