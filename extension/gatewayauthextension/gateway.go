// Package gatewayauthextension verifies assertions from a trusted gateway.
package gatewayauthextension

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/minuk-dev/opentelemetry-querier/component/extension/auth"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

func gatewayAuthenticator(cfg Config) (auth.AuthenticatorFunc, error) {
	err := cfg.validate()
	if err != nil {
		return nil, err
	}

	secret, err := os.ReadFile(cfg.SecretFile)
	if err != nil {
		return nil, fmt.Errorf("gateway identity secret file: %w", err)
	}

	secret = []byte(strings.TrimSpace(string(secret)))
	if len(secret) < minGatewaySecretBytes {
		return nil, errGatewaySecretSize
	}

	expected := sha256.Sum256(secret)

	return func(_ context.Context, headers http.Header) (auth.Principal, error) {
		supplied := headers.Values("X-Querier-Gateway-Secret")
		if len(supplied) != 1 {
			return auth.Principal{}, qerror.New(qerror.CodeUnauthenticated, "missing gateway credentials")
		}

		actual := sha256.Sum256([]byte(supplied[0]))
		if subtle.ConstantTimeCompare(actual[:], expected[:]) != 1 {
			return auth.Principal{}, qerror.New(qerror.CodeUnauthenticated, "invalid gateway credentials")
		}

		subjects := headers.Values("X-Querier-Principal")
		if len(subjects) != 1 || strings.TrimSpace(subjects[0]) == "" {
			return auth.Principal{}, qerror.New(qerror.CodeUnauthenticated, "invalid gateway principal")
		}

		return auth.Principal{
			Identity: qdata.Identity{
				Authority: cfg.Authority, Principal: subjects[0], Tenant: "", Scopes: nil,
				Groups: headers.Values("X-Querier-Group"),
				Roles:  headers.Values("X-Querier-Role"),
			},
			Tenants: headers.Values("X-Querier-Allowed-Tenant"),
		}, nil
	}, nil
}
