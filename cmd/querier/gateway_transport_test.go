package main

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/connector/crosssignalconnector"
	pb "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"

	"github.com/minuk-dev/opentelemetry-querier/extension/gatewayauthextension"
	"google.golang.org/grpc/codes"
)

func TestGatewayTenantSelection(t *testing.T) {
	t.Parallel()

	const secret = "test-gateway-assertion-secret-32-bytes"

	file := filepath.Join(t.TempDir(), "gateway")
	checkAuthErr(t, os.WriteFile(file, []byte(secret), 0600))
	cfg := &gatewayauthextension.Config{Authority: "gateway", SecretFile: file}
	transport := startAuthTransport(t, gatewayauthextension.NewFactory(), cfg)
	headers := http.Header{"X-Querier-Principal": {authUser}, "X-Querier-Allowed-Tenant": {authTenant}}

	denied := transport.check(t, headers, http.StatusUnauthorized, codes.Unauthenticated)
	if denied.Get("X-Querier-Gateway-Secret") != "" {
		t.Fatal("unexpected credential header")
	}

	headers.Set("X-Querier-Gateway-Secret", secret)
	transport.check(t, headers, http.StatusOK, codes.OK)
	headers.Add("X-Querier-Allowed-Tenant", "other")
	transport.check(t, headers, http.StatusForbidden, codes.PermissionDenied)
	headers.Set("X-Scope-OrgID", "outside")
	transport.check(t, headers, http.StatusForbidden, codes.PermissionDenied)
	headers.Set("X-Scope-OrgID", authTenant)
	transport.check(t, headers, http.StatusOK, codes.OK)
}

func TestVerifiedJoinScope(t *testing.T) {
	t.Parallel()

	var identity qdata.Identity

	identity.Authority, identity.Principal, identity.Tenant = "gateway", authUser, authTenant
	identity.Groups = []string{"reader"}
	ctx := qdata.WithIdentity(t.Context(), identity)

	var calls atomic.Int32

	check := func(ctx context.Context, query *qdata.Query) {
		calls.Add(1)

		id, verified := qdata.IdentityFromContext(ctx)
		if !verified || id.Principal != authUser || id.Tenant != authTenant || qdata.TenantID(query) != authTenant ||
			len(id.Groups) != 1 || id.Groups[0] != "reader" {
			t.Error("incorrect leaf identity")

			return
		}

		id.Groups[0] = "changed"

		qdata.SetTenantID(query, "changed")
	}
	handlers := map[qdata.Signal]pipeline.Handler{
		qdata.SignalMetrics: pipeline.HandlerFunc(func(ctx context.Context, q *qdata.Query) (*qdata.Result, error) {
			check(ctx, q)

			return &qdata.Result{Signal: qdata.SignalMetrics, Data: &pb.Result_Metrics{Metrics: new(qdata.Metrics)}}, nil
		}),
		qdata.SignalLogs: pipeline.HandlerFunc(func(ctx context.Context, q *qdata.Query) (*qdata.Result, error) {
			check(ctx, q)

			return &qdata.Result{Signal: qdata.SignalLogs, Data: &pb.Result_Logs{Logs: new(qdata.Logs)}}, nil
		}),
	}
	left, right := qdata.SelectNode(qdata.SignalMetrics, nil), qdata.SelectNode(qdata.SignalLogs, nil)
	match := &qdata.VectorMatch{On: []string{"job"}}
	parent := &qdata.Query{Plan: qdata.Plan(qdata.BinaryNode(qdata.BinAnd, left, right, match))}
	qdata.SetTenantID(parent, authTenant)
	_, err := crosssignalconnector.New(handlers).Dispatch(ctx, parent)
	checkAuthErr(t, err)

	parentID, _ := qdata.IdentityFromContext(ctx)
	if calls.Load() != 2 || qdata.TenantID(parent) != authTenant ||
		!slices.Equal(parentID.Groups, []string{"reader"}) {
		t.Fatal("operand altered the parent scope")
	}
}
