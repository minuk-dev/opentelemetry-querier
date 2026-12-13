package querier_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/minuk-dev/opentelemetry-querier/querier"
)

// writeConfig writes body to a temp file and returns its path.
func writeConfig(t *testing.T, body string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))

	return path
}

// pipelineConfig renders a minimal, otherwise-valid config with a single
// pipeline named id.
func pipelineConfig(id string) string {
	return fmt.Sprintf(
		"service:\n  pipelines:\n    %s:\n      acceptors: [otqp]\n      dispatchers: [prometheus]\n", id)
}

func TestLoadConfigPipelineSignalTyping(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		id      string
		wantErr bool
	}{
		{name: "metrics", id: "metrics", wantErr: false},
		{name: "logs with instance name", id: "logs/cross", wantErr: false},
		{name: "traces token maps to spans", id: "traces", wantErr: false},
		{name: "profiles", id: "profiles", wantErr: false},
		{name: "non-signal type rejected", id: "query/default", wantErr: true},
		{name: "arbitrary type rejected", id: "foo", wantErr: true},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			_, err := querier.LoadConfig(writeConfig(t, pipelineConfig(testCase.id)))
			if testCase.wantErr {
				require.ErrorContains(t, err, "signal")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestPipelineReferences(t *testing.T) {
	t.Parallel()

	const base = `
acceptors: {otqp/public: {}}
processors: {tenant/a: {}, tenant/b: {}}
dispatchers: {store/main: {}}
connectors: {%s}
service:
  pipelines:
    metrics/front:
      acceptors: [%s]
      processors: [%s]
      dispatchers: [%s]
    metrics/other:
      acceptors: [otqp]
      processors: [tenant/a]
      dispatchers: [store/main]
`

	for _, testCase := range []struct {
		name, connectors, input, processors, output, want string
	}{
		{"distinct instances and cross-pipeline reuse", "", "otqp/public", "tenant/a, tenant/b", "store/main", ""},
		{"duplicate processor", "", "otqp/public", "tenant/a, tenant/a", "store/main", "tenant/a"},
		{"duplicate input", "", "otqp/public, otqp/public", "", "store/main", "otqp/public"},
		{"missing named processor", "", "otqp/public", "tenant/wrong", "store/main", "tenant/wrong"},
		{"missing named input", "", "otqp/typo", "", "store/main", "otqp/typo"},
		{"missing named output", "", "otqp/public", "", "store/typo", "store/typo"},
		{"connector masks acceptor", "otqp/public: {}", "otqp/public", "", "store/main", "ambiguous"},
		{"connector masks dispatcher", "store/main: {}", "otqp/public", "", "store/main", "ambiguous"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			body := fmt.Sprintf(base, testCase.connectors, testCase.input, testCase.processors, testCase.output)

			_, err := querier.LoadConfig(writeConfig(t, body))
			if testCase.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, testCase.want)
		})
	}
}

func TestBuildRevalidatesPipeline(t *testing.T) {
	t.Parallel()
	cfg, err := querier.LoadConfig(writeConfig(t, pipelineConfig("metrics")))
	require.NoError(t, err)

	spec := cfg.Service.Pipelines["metrics"]
	spec.Processors = []string{"tenant", "tenant"}
	cfg.Service.Pipelines["metrics"] = spec

	var factories querier.Factories

	_, err = querier.Build(factories, cfg, buildInfo())
	require.ErrorContains(t, err, "duplicate processor")
	require.ErrorContains(t, err, "metrics")
}
