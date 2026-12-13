package crosssignalconnector

import (
	"context"
	"errors"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/connector"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

var errInvalidConfig = errors.New("crosssignalconnector: invalid config type")

// NewFactory returns the factory for the cross-signal connector.
func NewFactory() connector.Factory {
	return connector.NewFactory(
		component.MustNewType("crosssignal"),
		createDefaultConfig,
		createConnector,
	)
}

func createDefaultConfig() component.Config {
	return &Config{MaxRows: 0}
}

func createConnector(
	_ context.Context,
	_ component.Settings,
	cfg component.Config,
	targets map[qdata.Signal]pipeline.Handler,
) (connector.Connector, error) {
	conf, ok := cfg.(*Config)
	if !ok {
		return nil, errInvalidConfig
	}

	err := conf.validate()
	if err != nil {
		return nil, err
	}

	connector := New(targets)
	connector.maxRows = conf.MaxRows

	return connector, nil
}
