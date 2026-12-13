package scopeauthzprocessor

import (
	"context"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/processor"
)

// NewFactory registers the verified-scope policy processor.
func NewFactory() processor.Factory {
	return processor.NewFactory(
		component.MustNewType("scopeauthz"),
		createDefaultConfig,
		createProcessor,
	)
}

func createDefaultConfig() component.Config {
	return new(Config)
}

func createProcessor(_ context.Context, _ component.Settings, cfg component.Config) (processor.Processor, error) {
	config, ok := cfg.(*Config)
	if !ok || config == nil {
		return nil, errConfig
	}

	err := config.validate()
	if err != nil {
		return nil, err
	}

	return &scopeProcessor{Base: processor.Base{}, config: *config}, nil
}
