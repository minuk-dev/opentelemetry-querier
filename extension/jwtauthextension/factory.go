package jwtauthextension

import (
	"context"
	"errors"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/component/extension"
)

var errInvalidConfig = errors.New("jwtauth: invalid config type")

// NewFactory registers the jwtauth extension.
func NewFactory() extension.Factory {
	return extension.NewFactory(
		component.MustNewType("jwtauth"),
		createDefaultConfig,
		createExtension,
	)
}

func createDefaultConfig() component.Config {
	return new(Config)
}

func createExtension(_ context.Context, _ component.Settings, cfg component.Config) (extension.Extension, error) {
	config, ok := cfg.(*Config)
	if !ok {
		return nil, errInvalidConfig
	}

	return jwtAuthenticator(*config)
}
