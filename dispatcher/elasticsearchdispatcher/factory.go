package elasticsearchdispatcher

import (
	"context"
	"errors"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
)

// errInvalidConfig is returned when the factory receives an unexpected config type.
var errInvalidConfig = errors.New("elasticsearchdispatcher: invalid config type")

// NewFactory returns the factory for the Elasticsearch dispatcher.
func NewFactory() dispatcher.Factory {
	return dispatcher.NewFactory(
		component.MustNewType("elasticsearch"),
		createDefaultConfig,
		createDispatcher,
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		MaxResponseBytes: 0, MaxRecords: 0,
		Endpoint:  DefaultEndpoint,
		Index:     DefaultIndex,
		TimeField: DefaultTimeField,
		Size:      DefaultSize,
		Timeout:   defaultTimeout,
		Username:  "",
		Password:  "",
	}
}

func createDispatcher(_ context.Context, _ component.Settings, cfg component.Config) (dispatcher.Dispatcher, error) {
	conf, ok := cfg.(*Config)
	if !ok {
		return nil, errInvalidConfig
	}

	err := conf.validateLimits()
	if err != nil {
		return nil, err
	}

	return New(*conf), nil
}
