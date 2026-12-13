package athenzauthzprocessor //nolint:testpackage // Injects a signed policy fixture.

import (
	"bytes"
	"encoding/json"
	"log/slog"

	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AthenZ/athenz-authorizer/v5/policy"
	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/component/extension/auth"
	"github.com/minuk-dev/opentelemetry-querier/extension/athenzauthextension"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestAuthorizeQuery(t *testing.T) {
	t.Parallel()

	for _, scenario := range []struct {
		name                   string
		checkErr               error
		allowedIdentity, fresh bool
		want                   qerror.Code
	}{
		{"allowed", nil, true, true, qerror.CodeInternal},
		{"explicit deny", policy.ErrDenyByPolicy, true, true, qerror.CodePermissionDenied},
		{"unknown resource", policy.ErrNoMatch, true, true, qerror.CodePermissionDenied},
		{"wrong identity", nil, false, true, qerror.CodePermissionDenied},
		{"stale policy", nil, true, false, qerror.CodeUnavailable},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			proc := new(policyProcessor)
			proc.config.Action, proc.config.ResourcePrefix, proc.config.EnforceLabel = "query", "queries", "team_id"
			proc.config.MaxPolicyAge = time.Minute
			proc.domain = "team"
			proc.allows = func(qdata.Identity) bool { return scenario.allowedIdentity }

			proc.check = func(_ context.Context, domain string, roles []string, action, resource string) error {
				require.Equal(t, "team", domain)
				require.Equal(t, []string{"reader"}, roles)
				require.Equal(t, "query", action)
				require.Equal(t, "team:queries.metrics", resource)

				return scenario.checkErr
			}
			if scenario.fresh {
				proc.lastRefresh.Store(time.Now().UnixNano())
			}

			query := &qdata.Query{Signal: qdata.SignalMetrics}
			ctx := qdata.WithIdentity(t.Context(), qdata.Identity{
				Authority: "athenz:team", Principal: "alice", Tenant: "a", Roles: []string{"reader"}, Groups: nil, Scopes: nil,
			})

			err := proc.ProcessQuery(ctx, query)
			if scenario.want != qerror.CodeInternal {
				require.Equal(t, scenario.want, qerror.CodeOf(err))
				require.Empty(t, query.GetEnforcedMatchers())

				return
			}

			require.NoError(t, err)
			require.Len(t, query.GetEnforcedMatchers(), 1)
			require.Equal(t, "a", query.GetEnforcedMatchers()[0].GetValue())
		})
	}
}

type policyFixture struct {
	auth.AuthenticatorFunc

	healthy atomic.Bool
	checks  int
	updates atomic.Int32
}

func (f *policyFixture) GetComponent(kind, name string) any {
	if kind == "extension" && name == "athenz/test" {
		return f
	}

	return nil
}

func (*policyFixture) Domain() string { return "team" }

func (*policyFixture) AllowsIdentity(id qdata.Identity) bool { return id.Authority == "athenz:team" }

func (f *policyFixture) NewPolicyCache() (athenzauthextension.PolicyCache, error) {
	return athenzauthextension.PolicyCache{
		Update: func(context.Context) error {
			f.updates.Add(1)

			if !f.healthy.Load() {
				return context.DeadlineExceeded
			}

			return nil
		},
		CheckPolicy: func(context.Context, string, []string, string, string) error {
			f.checks++

			return nil
		},
	}, nil
}

func TestPolicyExpiryAndRecovery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		source := new(policyFixture)
		source.healthy.Store(true)

		var settings component.Settings

		cfg := &Config{Authenticator: "athenz/test", Action: "query", ResourcePrefix: "queries",
			EnforceLabel: "tenant", RefreshInterval: time.Second, MaxPolicyAge: 2 * time.Second}
		proc, err := NewFactory().CreateProcessor(t.Context(), settings, cfg)
		require.NoError(t, err)

		startup, cancel := context.WithCancel(t.Context())
		defer cancel()

		require.NoError(t, proc.Start(startup, source))

		defer func() { require.NoError(t, proc.Shutdown(t.Context())) }()

		cancel()
		synctest.Wait()
		source.healthy.Store(false)

		var identity qdata.Identity

		identity.Authority, identity.Tenant, identity.Principal = "athenz:team", "blue", "alice"
		identity.Roles = []string{"reader"}
		ctx := qdata.WithIdentity(t.Context(), identity)
		query := func() *qdata.Query { return &qdata.Query{Signal: qdata.SignalMetrics} }

		time.Sleep(time.Second)
		synctest.Wait()
		require.NoError(t, proc.ProcessQuery(ctx, query()))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(proc.ProcessQuery(ctx, query())))
		require.Equal(t, 1, source.checks)
		source.healthy.Store(true)
		time.Sleep(time.Second)
		synctest.Wait()

		recovered := query()
		require.NoError(t, proc.ProcessQuery(ctx, recovered))
		require.Len(t, recovered.GetEnforcedMatchers(), 1)
		require.Equal(t, "blue", recovered.GetEnforcedMatchers()[0].GetValue())
		require.Equal(t, 2, source.checks)
		require.NoError(t, proc.Shutdown(t.Context()))

		stopped := source.updates.Load()

		time.Sleep(3 * time.Second)
		synctest.Wait()
		require.Equal(t, stopped, source.updates.Load())
	})
}

func TestScopedRefreshWarning(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"east", "west"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var (
					logs     bytes.Buffer
					settings component.Settings
				)

				factory := NewFactory()
				settings.ID = component.NewIDWithName(factory.Type(), name)
				settings.Logger = slog.New(slog.NewJSONHandler(&logs, nil)).With("component", settings.ID.String())
				source := new(policyFixture)
				source.healthy.Store(true)

				cfg := &Config{Authenticator: "athenz/test", Action: "query", ResourcePrefix: "queries",
					EnforceLabel: "tenant", RefreshInterval: time.Second, MaxPolicyAge: time.Minute}
				target, err := factory.CreateProcessor(t.Context(), settings, cfg)
				require.NoError(t, err)
				require.NoError(t, target.Start(t.Context(), source))
				source.healthy.Store(false)
				synctest.Wait()
				time.Sleep(time.Second)
				synctest.Wait()
				require.NoError(t, target.Shutdown(t.Context()))

				var event map[string]any
				require.NoError(t, json.Unmarshal(logs.Bytes(), &event))
				require.Equal(t, "Athenz policy refresh failed", event["msg"])
				require.Equal(t, settings.ID.String(), event["component"])
				require.Equal(t, "team", event["domain"])
				require.Equal(t, "WARN", event["level"])
				require.Len(t, event, 5)
			})
		})
	}
}
