package athenzauthextension //nolint:testpackage // Injects a role verifier.

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/component"

	"github.com/AthenZ/athenz-authorizer/v5/role"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestVerifyRoleToken(t *testing.T) {
	t.Parallel()

	for _, scenario := range []struct {
		name, domain string
		verifyErr    error
		stale        bool
		want         qerror.Code
	}{
		{"allowed", "team", nil, false, qerror.CodeInternal},
		{"wrong domain", "other", nil, false, qerror.CodePermissionDenied},
		{"invalid token", "team", role.ErrRoleTokenInvalid, false, qerror.CodeUnauthenticated},
		{"stale keys", "team", nil, true, qerror.CodeUnavailable},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			auth := new(Authenticator)
			auth.cfg.Domain, auth.cfg.Tenant, auth.cfg.MaxKeyAge = "team", "a", time.Minute

			auth.verify = func(string) (*role.Token, error) {
				token := new(role.Token)
				token.Domain, token.Principal, token.Roles = scenario.domain, "alice", []string{"reader"}

				return token, scenario.verifyErr
			}
			if !scenario.stale {
				auth.lastRefresh.Store(time.Now().UnixNano())
			}

			principal, err := auth.Authenticate(t.Context(), http.Header{"Athenz-Role-Auth": {"role-token"}})
			if scenario.want != qerror.CodeInternal {
				require.Equal(t, scenario.want, qerror.CodeOf(err))

				return
			}

			require.NoError(t, err)
			require.Equal(t, "alice", principal.Principal)
			require.Equal(t, []string{"reader"}, principal.Roles)
			require.Equal(t, []string{"a"}, principal.Tenants)
		})
	}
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
				cfg := &Config{Domain: "team", Tenant: "tenant",
					ZTSURL: "https://zts.invalid", RefreshInterval: time.Second, MaxKeyAge: time.Minute}
				instance, err := factory.CreateExtension(t.Context(), settings, cfg)
				require.NoError(t, err)

				target, ok := instance.(*Authenticator)
				require.True(t, ok)

				var healthy atomic.Bool
				healthy.Store(true)

				target.refresh = func(context.Context) error {
					if healthy.Load() {
						return nil
					}

					return context.DeadlineExceeded
				}
				require.NoError(t, target.Start(t.Context(), nil))
				healthy.Store(false)
				synctest.Wait()
				time.Sleep(time.Second)
				synctest.Wait()
				require.NoError(t, target.Shutdown(t.Context()))

				var event map[string]any
				require.NoError(t, json.Unmarshal(logs.Bytes(), &event))
				require.Equal(t, "Athenz key refresh failed", event["msg"])
				require.Equal(t, settings.ID.String(), event["component"])
				require.Equal(t, "team", event["domain"])
				require.Equal(t, "WARN", event["level"])
				require.Len(t, event, 5)
			})
		})
	}
}
