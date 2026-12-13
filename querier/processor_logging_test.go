package querier //nolint:testpackage // Inject a service logger without replacing the process-wide default.

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/stretchr/testify/require"
)

func TestProcessorLoggerPerPipeline(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	svc := new(Service)
	svc.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	typ := component.MustNewType("capture")

	var settings []component.Settings

	factory := processor.NewFactory(typ, func() component.Config { return new(struct{}) },
		func(_ context.Context, set component.Settings, _ component.Config) (processor.Processor, error) {
			settings = append(settings, set)

			return processor.Base{}, nil
		})

	var factories Factories

	factories.Processors = map[component.Type]processor.Factory{typ: factory}

	const id = "capture/shared"

	cfg := new(Config)
	cfg.Processors = map[string]map[string]any{id: {}}

	names := []string{"metrics/public", "metrics/private"}
	for _, name := range names {
		_, err := svc.buildProcessors(factories, cfg, name, []string{id})
		require.NoError(t, err)
	}

	require.Len(t, settings, len(names))

	for index, set := range settings {
		logs.Reset()
		set.Logger.WarnContext(t.Context(), "refresh failed")

		var event map[string]any
		require.NoError(t, json.Unmarshal(logs.Bytes(), &event))
		require.Equal(t, id, event["component"])
		require.Equal(t, names[index], event["pipeline"])
	}
}

func TestProcessorFactoryErrorIdentifiesPipeline(t *testing.T) {
	t.Parallel()

	svc := new(Service)
	svc.logger = slog.Default()
	typ := component.MustNewType("capture")
	factory := processor.NewFactory(typ, func() component.Config { return new(struct{}) },
		func(context.Context, component.Settings, component.Config) (processor.Processor, error) {
			return nil, context.Canceled
		})

	var factories Factories

	factories.Processors = map[component.Type]processor.Factory{typ: factory}
	_, err := svc.buildProcessors(factories, new(Config), "metrics/private", []string{"capture"})
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "metrics/private")
	require.ErrorContains(t, err, "capture")
}
