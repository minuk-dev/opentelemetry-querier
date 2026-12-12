// Package auth defines the authentication contract independently of pipeline and transport implementations.
package auth

import (
	"context"
	"net/http"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/component/extension"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

// Principal carries a verified identity and the tenant scope issued by its authenticator.
type Principal struct {
	qdata.Identity

	Tenants []string
}

// ServerAuthenticator verifies transport credentials before the query pipeline.
type ServerAuthenticator interface {
	extension.Extension

	Authenticate(ctx context.Context, headers http.Header) (Principal, error)
}

// AuthenticatorFunc adapts a verifier that needs no lifecycle hooks.
type AuthenticatorFunc func(context.Context, http.Header) (Principal, error)

// Start is a no-op.
func (AuthenticatorFunc) Start(context.Context, component.Host) error { return nil }

// Shutdown is a no-op.
func (AuthenticatorFunc) Shutdown(context.Context) error { return nil }

// Authenticate verifies transport credentials.
func (verify AuthenticatorFunc) Authenticate(ctx context.Context, headers http.Header) (Principal, error) {
	return verify(ctx, headers)
}
