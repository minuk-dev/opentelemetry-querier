// Package scopeauthzprocessor requires scopes on the verified request identity.
package scopeauthzprocessor

import (
	"context"
	"slices"

	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

type scopeProcessor struct {
	processor.Base

	config Config
}

func (p *scopeProcessor) ProcessQuery(ctx context.Context, _ *qdata.Query) error {
	identity, verified := qdata.IdentityFromContext(ctx)
	if !verified || identity.Authority != p.config.Issuer {
		return qerror.New(qerror.CodePermissionDenied, "scopeauthz: verified issuer required")
	}

	for _, scope := range p.config.RequiredScopes {
		if !slices.Contains(identity.Scopes, scope) {
			return qerror.New(qerror.CodePermissionDenied, "scopeauthz: required scope missing")
		}
	}

	return nil
}
