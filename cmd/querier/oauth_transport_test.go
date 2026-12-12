package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/extension/oauthauthextension"
	"github.com/minuk-dev/opentelemetry-querier/processor/scopeauthzprocessor"
	"google.golang.org/grpc/codes"
)

func TestOAuthScopeAdmission(t *testing.T) {
	t.Parallel()
	signer := newSigningFixture(t)

	var settings component.Settings

	policy := &scopeauthzprocessor.Config{Issuer: signer.config.Issuer, RequiredScopes: []string{"query"}}
	factories, err := components()
	checkAuthErr(t, err)

	factory := factories.Processors[component.MustNewType("scopeauthz")]
	if factory == nil {
		t.Fatal("scope authorization missing from distribution")
	}

	proc, err := factory.CreateProcessor(t.Context(), settings, policy)
	checkAuthErr(t, err)

	cfg := &oauthauthextension.Config{JWT: &signer.config, Introspection: nil}
	transport := startAuthTransport(t, oauthauthextension.NewFactory(), cfg, proc)
	access := func(scope string) http.Header {
		return signer.headers(t, func(token *jwt.Token, claims jwt.MapClaims) {
			token.Header["typ"] = "at+jwt"
			claims["scope"] = scope
			claims["client_id"] = "client"
			claims["jti"] = "request"
			claims["iat"] = time.Now().Unix()
		})
	}

	transport.check(t, http.Header{}, http.StatusUnauthorized, codes.Unauthenticated)
	transport.check(t, signer.headers(t, nil), http.StatusUnauthorized, codes.Unauthenticated)
	transport.check(t, access("read"), http.StatusForbidden, codes.PermissionDenied)
	transport.check(t, access("read query"), http.StatusOK, codes.OK)
}
