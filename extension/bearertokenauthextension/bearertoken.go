// Package bearertokenauthextension authenticates static bearer credentials.
package bearertokenauthextension

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/minuk-dev/opentelemetry-querier/component/extension/auth"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

func bearerAuthenticator(config *Config) auth.AuthenticatorFunc {
	hashes := make([][sha256.Size]byte, 0, len(config.Tokens))
	for _, token := range config.Tokens {
		hashes = append(hashes, sha256.Sum256([]byte(token)))
	}

	identity := qdata.Identity{
		Authority: config.Authority, Principal: config.Principal, Tenant: "", Groups: nil, Roles: nil, Scopes: nil,
	}

	return auth.AuthenticatorFunc(func(_ context.Context, headers http.Header) (auth.Principal, error) {
		if validToken(headers.Values("Authorization"), hashes) {
			return auth.Principal{Identity: identity, Tenants: config.Tenants}, nil
		}

		return auth.Principal{}, qerror.New(qerror.CodeUnauthenticated, "missing or invalid Bearer credentials")
	})
}

func validToken(values []string, hashes [][sha256.Size]byte) bool {
	if len(values) != 1 {
		return false
	}

	scheme, token, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") {
		return false
	}

	actual := sha256.Sum256([]byte(token))

	matches := 0
	for _, expected := range hashes {
		matches |= subtle.ConstantTimeCompare(actual[:], expected[:])
	}

	return matches == 1
}
