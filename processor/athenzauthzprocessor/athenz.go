// Package athenzauthzprocessor checks signed Athenz policy for authenticated queries.
package athenzauthzprocessor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/component/extension/auth"
	"github.com/minuk-dev/opentelemetry-querier/extension/athenzauthextension"
	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

var errExtension = errors.New("athenzauthz: expected an enabled athenzauth extension")

// The host owns the authenticator. Each pipeline owns its policy cache
// and stops its own refresh loop before the extension shuts down.
type policySource interface {
	auth.ServerAuthenticator
	Domain() string
	AllowsIdentity(identity qdata.Identity) bool
	NewPolicyCache() (athenzauthextension.PolicyCache, error)
}

var _ policySource = (*athenzauthextension.Authenticator)(nil)

type policyProcessor struct {
	processor.Base

	config      Config
	domain      string
	allows      func(qdata.Identity) bool
	check       func(context.Context, string, []string, string, string) error
	logger      *slog.Logger
	lastRefresh atomic.Int64
	cancel      context.CancelFunc
	done        chan struct{}
}

func (p *policyProcessor) Start(ctx context.Context, host component.Host) error {
	source, ok := host.GetComponent("extension", p.config.Authenticator).(policySource)
	if !ok {
		return errExtension
	}

	cache, err := source.NewPolicyCache()
	if err != nil {
		return fmt.Errorf("initialize Athenz policy: %w", err)
	}

	if cache.Update == nil || cache.CheckPolicy == nil {
		return errExtension
	}

	err = cache.Update(ctx)
	if err != nil {
		return fmt.Errorf("refresh initial Athenz policy: %w", err)
	}

	p.domain = source.Domain()
	p.allows = source.AllowsIdentity
	p.check = cache.CheckPolicy
	p.lastRefresh.Store(time.Now().UnixNano())

	background, cancel := context.WithCancel(context.WithoutCancel(ctx))
	p.cancel = cancel

	p.done = make(chan struct{})
	go p.refresh(background, cache.Update)

	return nil
}

func (p *policyProcessor) Shutdown(ctx context.Context) error {
	if p.cancel == nil {
		return nil
	}

	p.cancel()

	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("stop Athenz policy refresh: %w", ctx.Err())
	}
}

func (p *policyProcessor) SecurityRequirements() processor.SecurityRequirements {
	return processor.SecurityRequirements{
		ResolvesTenant: false, NeedsTenant: false,
		RegistersEnforcement: p.config.EnforceLabel != "", AppliesEnforcement: false,
	}
}

func (p *policyProcessor) ProcessQuery(ctx context.Context, query *qdata.Query) error {
	identity, ok := qdata.IdentityFromContext(ctx)
	if !ok || p.allows == nil || !p.allows(identity) || len(identity.Roles) == 0 {
		return qerror.New(qerror.CodePermissionDenied, "verified Athenz roles required")
	}

	if time.Since(time.Unix(0, p.lastRefresh.Load())) > p.config.MaxPolicyAge {
		return qerror.New(qerror.CodeUnavailable, "Athenz policy unavailable")
	}

	err := p.checkResources(ctx, query, identity.Roles)
	if err != nil {
		return err
	}

	if p.config.EnforceLabel != "" {
		query.EnforcedMatchers = append(query.EnforcedMatchers, &qdata.LabelMatcher{
			Name: p.config.EnforceLabel, Op: qdata.MatchEqual, Value: identity.Tenant,
		})
	}

	return nil
}

func (p *policyProcessor) refresh(ctx context.Context, update func(context.Context) error) {
	defer close(p.done)

	ticker := time.NewTicker(p.config.RefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := update(ctx)
			if err != nil {
				p.logger.Warn("Athenz policy refresh failed", "domain", p.domain)

				continue
			}

			p.lastRefresh.Store(time.Now().UnixNano())
		}
	}
}

func (p *policyProcessor) checkResources(ctx context.Context, query *qdata.Query, roles []string) error {
	signals := qdata.QuerySignals(query)
	if len(signals) == 0 {
		return qerror.New(qerror.CodePermissionDenied, "missing Athenz query resource")
	}

	for _, signal := range signals {
		if signal == qdata.SignalUnspecified {
			return qerror.New(qerror.CodePermissionDenied, "missing Athenz query resource")
		}

		kind := strings.ToLower(strings.TrimPrefix(signal.String(), "SIGNAL_"))
		resource := p.domain + ":" + p.config.ResourcePrefix + "." + kind

		err := p.check(ctx, p.domain, roles, p.config.Action, resource)
		if err != nil {
			if ctx.Err() != nil {
				return qerror.UpstreamTransportError(ctx.Err())
			}

			return qerror.New(qerror.CodePermissionDenied, "Athenz policy denied query")
		}
	}

	return nil
}
