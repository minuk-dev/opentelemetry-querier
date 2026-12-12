package pipeline_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/processor"
	"go.opentelemetry.io/otel/trace"

	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestAuthorizationAudit(t *testing.T) {
	t.Parallel()

	for _, scenario := range []struct {
		name          string
		authenticated bool
		decision      string
	}{
		{"allowed", true, "allow"},
		{"credentials denied", false, "deny"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			var output bytes.Buffer

			var backend identityBackend

			pipe := pipeline.New("test", nil, &backend)
			pipe.AuditLogger = slog.New(slog.NewJSONHandler(&output, nil))
			query := &qdata.Query{Header: map[string]*qdata.HeaderValues{"Authorization": {Values: []string{"secret-token"}}}}
			qdata.SetMetadata(query, "client-principal", "spoofed-user")

			if scenario.authenticated {
				ctx := qdata.WithIdentity(t.Context(), qdata.Identity{
					Authority: "idp", Principal: "alice", Tenant: "a", Groups: nil, Roles: nil, Scopes: nil,
				})
				_, err := pipe.Handle(ctx, query)
				require.NoError(t, err)
			} else {
				pipe.AuthenticationFailed(t.Context(), qerror.New(qerror.CodeUnauthenticated, "credential secret-token"))
			}

			require.NotContains(t, output.String(), "secret-token")
			require.NotContains(t, output.String(), "spoofed-user")

			var event map[string]any
			require.NoError(t, json.Unmarshal(output.Bytes(), &event))
			require.Equal(t, scenario.decision, event["decision"])
			require.NotEmpty(t, event["request_id"])
			require.NotContains(t, event, "trace_id")
			require.NotContains(t, event, "span_id")

			if scenario.authenticated {
				require.Equal(t, "alice", event["principal"])
				require.Equal(t, "a", event["tenant"])
			} else {
				require.Empty(t, event["principal"])
				require.Empty(t, backend.seen.Principal)
			}
		})
	}
}

type denyAuditPolicy struct{ processor.Base }

func (denyAuditPolicy) ProcessQuery(context.Context, *qdata.Query) error {
	return qerror.New(qerror.CodePermissionDenied, "private denial")
}

func TestAuditVerifiedPolicyDenial(t *testing.T) {
	t.Parallel()

	var (
		output  bytes.Buffer
		backend identityBackend
	)

	pipe := pipeline.New("metrics", []processor.Processor{new(denyAuditPolicy)}, &backend)
	pipe.AuditLogger = slog.New(slog.NewJSONHandler(&output, nil))

	var config trace.SpanContextConfig

	config.TraceID = trace.TraceID{1}
	config.SpanID = trace.SpanID{2}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(config))
	ctx = qdata.WithIdentity(ctx, qdata.Identity{Authority: "gateway", Principal: "alice", Tenant: "blue",
		Roles: nil, Groups: nil, Scopes: nil})
	query := &qdata.Query{Header: map[string]*qdata.HeaderValues{"Authorization": {Values: []string{"private token"}}}}
	qdata.SetMetadata(query, "extra", "private query")
	_, err := pipe.Handle(ctx, query)
	require.Equal(t, qerror.CodePermissionDenied, qerror.CodeOf(err))
	require.Empty(t, backend.seen.Principal)
	require.NotContains(t, output.String(), "private")

	var event map[string]any
	require.NoError(t, json.Unmarshal(output.Bytes(), &event))
	require.Equal(t, "deny", event["decision"])
	require.Equal(t, "request_policy", event["reason"])
	require.Equal(t, "alice", event["principal"])
	require.Equal(t, "blue", event["tenant"])
	require.Equal(t, config.TraceID.String(), event["trace_id"])
	require.Equal(t, config.SpanID.String(), event["span_id"])
	require.NotEmpty(t, event["request_id"])
}
