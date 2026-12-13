package athenzauthextension

import (
	"cmp"
	"context"
	"errors"
	"log/slog"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/component/extension"
)

var errInvalidConfig = errors.New("athenzauth: invalid config type")

// NewFactory registers the athenzauth extension.
func NewFactory() extension.Factory {
	return extension.NewFactory(
		component.MustNewType("athenzauth"),
		createDefaultConfig,
		createExtension,
	)
}

func createDefaultConfig() component.Config {
	return new(Config)
}

func createExtension(
	_ context.Context, settings component.Settings, cfg component.Config,
) (extension.Extension, error) {
	config, ok := cfg.(*Config)
	if !ok {
		return nil, errInvalidConfig
	}

	return newAuthenticator(*config, cmp.Or(settings.Logger, slog.Default()))
}
