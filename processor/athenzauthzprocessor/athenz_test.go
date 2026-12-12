package athenzauthzprocessor //nolint:testpackage // Injects a signed policy fixture.

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AthenZ/athenz-authorizer/v5/policy"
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

func TestPolicyExpiryAndRecovery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		proc := new(policyProcessor)
		proc.config.RefreshInterval = time.Second
		proc.config.MaxPolicyAge = 2 * time.Second
		proc.config.EnforceLabel = "tenant"
		proc.lastRefresh.Store(time.Now().UnixNano())
		proc.allows = func(qdata.Identity) bool { return true }
		checks := 0
		proc.check = func(context.Context, string, []string, string, string) error {
			checks++

			return nil
		}
		proc.done = make(chan struct{})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var healthy atomic.Bool

		go proc.refresh(ctx, func(context.Context) error {
			if !healthy.Load() {
				return context.DeadlineExceeded
			}

			return nil
		})

		synctest.Wait()

		var identity qdata.Identity

		identity.Authority, identity.Tenant, identity.Principal = "athenz:team", "blue", "alice"
		identity.Roles = []string{"reader"}
		ctx = qdata.WithIdentity(ctx, identity)
		query := func() *qdata.Query { return &qdata.Query{Signal: qdata.SignalMetrics} }

		time.Sleep(time.Second)
		synctest.Wait()
		require.NoError(t, proc.ProcessQuery(ctx, query()))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Equal(t, qerror.CodeUnavailable, qerror.CodeOf(proc.ProcessQuery(ctx, query())))
		require.Equal(t, 1, checks)
		healthy.Store(true)
		time.Sleep(time.Second)
		synctest.Wait()

		recovered := query()
		require.NoError(t, proc.ProcessQuery(ctx, recovered))
		require.Len(t, recovered.GetEnforcedMatchers(), 1)
		require.Equal(t, "blue", recovered.GetEnforcedMatchers()[0].GetValue())
		require.Equal(t, 2, checks)
		cancel()
		<-proc.done
	})
}
