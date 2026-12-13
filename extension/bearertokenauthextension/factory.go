package bearertokenauthextension

import (
	"context"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/component/extension"
)

// NewFactory registers the static bearer authenticator.
func NewFactory() extension.Factory {
	return extension.NewFactory(
		component.MustNewType("bearertokenauth"),
		createDefaultConfig,
		createExtension,
	)
}

func createDefaultConfig() component.Config {
	return new(Config)
}

func createExtension(_ context.Context, _ component.Settings, cfg component.Config) (extension.Extension, error) {
	config, ok := cfg.(*Config)
	if !ok || config == nil {
		return nil, errConfig
	}

	err := config.validate()
	if err != nil {
		return nil, err
	}

	return bearerAuthenticator(config), nil
}
