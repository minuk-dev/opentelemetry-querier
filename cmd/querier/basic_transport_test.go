package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/acceptor/prometheusacceptor"
	"github.com/minuk-dev/opentelemetry-querier/extension/basicauthextension"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
)

const (
	invalidPassword = "incorrect fixture password"
	challenge       = `Basic realm="queries"`
)

func TestBasicAcrossTransports(t *testing.T) {
	t.Parallel()

	const password = "local fixture password"

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	checkAuthErr(t, err)
	path := filepath.Join(t.TempDir(), "hash")
	checkAuthErr(t, os.WriteFile(path, hash, 0600))
	cfg := &basicauthextension.Config{Realm: "queries", Authority: "local",
		Accounts: map[string]basicauthextension.BasicAccount{authUser: {HashFile: path, Tenants: []string{authTenant}}}}
	transport := startAuthTransport(t, basicauthextension.NewFactory(), cfg)

	var nativeConfig prometheusacceptor.Config

	native := prometheusacceptor.New(nativeConfig, transport.handler).Handler()
	headersFor := func(value string) http.Header {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		req.SetBasicAuth(authUser, value)

		return req.Header
	}
	valid, wrong := headersFor(password), headersFor(invalidPassword)

	for _, headers := range []http.Header{{}, {"Authorization": {"Basic invalid"}}, wrong} {
		reply := transport.check(t, headers, http.StatusUnauthorized, codes.Unauthenticated)
		if reply.Get("WWW-Authenticate") != challenge {
			t.Fatal("missing Basic challenge")
		}

		before := transport.backend.calls.Load()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/query?query=up", nil)
		req.Header = headers.Clone()
		response := httptest.NewRecorder()
		native.ServeHTTP(response, req)

		if response.Code != http.StatusUnauthorized || response.Header().Get("WWW-Authenticate") != challenge {
			t.Fatal("wrong native challenge")
		}

		if strings.Contains(response.Body.String(), invalidPassword) ||
			strings.Contains(response.Body.String(), wrong.Get("Authorization")) {
			t.Fatal("credential in error response")
		}

		transport.checkCalls(t, before, false)
	}

	transport.check(t, valid, http.StatusOK, codes.OK)
	before := transport.backend.calls.Load()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/query?query=up", nil)
	req.Header = valid.Clone()
	response := httptest.NewRecorder()
	native.ServeHTTP(response, req)

	if response.Code != http.StatusOK {
		t.Fatalf("Prometheus returned %d", response.Code)
	}

	transport.checkCalls(t, before, true)
}
