package athenzauthzprocessor

import (
	"cmp"
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/processor"
)

// NewFactory registers the Athenz authorization processor.
func NewFactory() processor.Factory {
	return processor.NewFactory(
		component.MustNewType("athenzauthz"),
		createDefaultConfig,
		createProcessor,
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		Authenticator: "", Action: "query", ResourcePrefix: "query", EnforceLabel: "",
		RefreshInterval: defaultRefresh, MaxPolicyAge: defaultMaxPolicyAge,
	}
}

func createProcessor(
	_ context.Context, settings component.Settings, cfg component.Config,
) (processor.Processor, error) {
	config, ok := cfg.(*Config)
	if !ok || config == nil {
		return nil, errConfig
	}

	err := config.validate()
	if err != nil {
		return nil, err
	}

	return &policyProcessor{
		logger: cmp.Or(settings.Logger, slog.Default()),
		Base:   processor.Base{}, config: *config, domain: "", allows: nil, check: nil,
		lastRefresh: atomic.Int64{}, cancel: nil, done: nil,
	}, nil
}
