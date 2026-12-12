package main

import (
	"net/http"
	"testing"

	"github.com/golang-jwt/jwt/v5"
	"github.com/minuk-dev/opentelemetry-querier/extension/jwtauthextension"
	"github.com/minuk-dev/opentelemetry-querier/processor/queryrewriteprocessor"
	"github.com/minuk-dev/opentelemetry-querier/processor/simpleauthzprocessor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"google.golang.org/grpc/codes"
)

func TestVerifiedGroupTransport(t *testing.T) {
	t.Parallel()
	signer := newSigningFixture(t)

	var cfg simpleauthzprocessor.Config

	cfg.GroupRules = []simpleauthzprocessor.GroupRule{
		{Groups: []string{"readers"}, Effect: "allow", EnforceLabels: []simpleauthzprocessor.EnforceLabel{
			{Name: "region", Value: "east", FromTenant: false}}},
		{Groups: []string{"blocked"}, Effect: "deny", EnforceLabels: nil},
	}
	checkAuthErr(t, simpleauthzprocessor.Validate(cfg))
	policy := simpleauthzprocessor.New(cfg)

	var rewriteCfg queryrewriteprocessor.Config

	rewrite := queryrewriteprocessor.New(rewriteCfg)
	transport := startAuthTransport(t, jwtauthextension.NewFactory(), &signer.config, policy, rewrite)
	groups := func(value any) http.Header {
		headers := signer.headers(t, func(_ *jwt.Token, claims jwt.MapClaims) {
			if value != nil {
				claims["groups"] = value
			}
		})
		headers.Set("X-Querier-Group", "readers")

		return headers
	}
	transport.check(t, groups(17), http.StatusUnauthorized, codes.Unauthenticated)

	for _, claim := range []any{nil, []string{"guest"}, []string{"readers", "blocked"}} {
		transport.check(t, groups(claim), http.StatusForbidden, codes.PermissionDenied)
	}

	transport.check(t, groups([]string{"readers"}), http.StatusOK, codes.OK)
	checkRegion(t, transport.backend.last.Load().GetPlan().GetRoot())

	var identity qdata.Identity

	identity.Groups = []string{"readers"}
	identity.Principal, identity.Tenant = authUser, authTenant
	ctx := qdata.WithIdentity(t.Context(), identity)
	left := qdata.SelectNode(qdata.SignalMetrics, nil)
	right := qdata.SelectNode(qdata.SignalLogs, nil)
	query := &qdata.Query{Plan: qdata.Plan(qdata.BinaryNode(qdata.BinAnd, left, right, nil))}
	checkAuthErr(t, policy.ProcessQuery(ctx, query))
	checkAuthErr(t, rewrite.ProcessQuery(ctx, query))
	checkRegion(t, left)
	checkRegion(t, right)
}

func checkRegion(t *testing.T, node *qdata.Node) {
	t.Helper()

	matchers, ok := qdata.FlattenConjunction([]*qdata.Predicate{node.GetSelect().GetFilter()})
	if !ok || len(matchers) != 1 {
		t.Fatal("expected one enforced selector constraint")
	}

	matcher := matchers[0]
	if matcher.GetName() != "region" || matcher.GetValue() != "east" || matcher.GetOp() != qdata.MatchEqual {
		t.Fatal("wrong selector constraint")
	}
}
