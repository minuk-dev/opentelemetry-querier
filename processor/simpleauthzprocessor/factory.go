package simpleauthzprocessor

import (
	"context"
	"errors"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/processor"
)

// errInvalidConfig is returned when the factory receives an unexpected config type.
var errInvalidConfig = errors.New("simpleauthz: invalid config type")

// NewFactory returns the factory for the simple authorization processor.
func NewFactory() processor.Factory {
	return processor.NewFactory(
		component.MustNewType("simpleauthz"),
		createDefaultConfig,
		createProcessor,
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		GroupRules:     nil,
		SubjectHeader:  DefaultSubjectHeader,
		FromTenant:     false,
		DefaultSubject: "",
		Required:       false,
		DefaultEffect:  EffectDeny,
		Rules:          nil,
	}
}

func createProcessor(_ context.Context, _ component.Settings, cfg component.Config) (processor.Processor, error) {
	conf, ok := cfg.(*Config)
	if !ok {
		return nil, errInvalidConfig
	}

	err := Validate(*conf)
	if err != nil {
		return nil, err
	}

	return New(*conf), nil
}
