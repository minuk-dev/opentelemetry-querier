// Package shardconnector routes a single signal to partitioned leaf pipelines.
package shardconnector

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/connector"
	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

// Config selects independently registered routing and fallback implementations.
type Config struct {
	MaxReadBytes int64   `mapstructure:"max_read_bytes"`
	Strategy     Routing `mapstructure:"strategy"`
	Fallback     string  `mapstructure:"fallback"`
	DefaultShard string  `mapstructure:"default_shard"`
	Parallelism  int     `mapstructure:"parallelism"`
	MaxItems     int     `mapstructure:"max_items"`
	MaxBytes     int64   `mapstructure:"max_bytes"`

	// PartialAggregation enables shard-local min, max and count for compatible targets.
	PartialAggregation bool `mapstructure:"partial_aggregation"`
}

// Routing describes the default label partition or selects a custom strategy.
type Routing struct {
	Type   string            `mapstructure:"type"`
	Label  string            `mapstructure:"label"`
	Routes map[string]string `mapstructure:"routes"`
}

// Strategy selects target IDs. An empty selection invokes the configured policy.
// The executor derives isolated subqueries from the original authorized query.
type Strategy interface {
	Select(query *qdata.Query, targets []string) []string
}

// Policy handles an unresolved route before any backend calls.
type Policy interface {
	Resolve(query *qdata.Query, targets []string) ([]string, error)
}

// Registry supplies additional strategies and policies to a custom distribution.
// Implementations must be safe for concurrent calls.
type Registry struct {
	Strategies map[string]Strategy
	Policies   map[string]Policy
}

type factory struct{ Registry }

var errConfig = errors.New("invalid shard connector configuration")

// NewFactory registers the built-in label strategy and all three policies.
func NewFactory() connector.Factory { return new(factory) }

// NewFactoryWithRegistry registers additional algorithms by name.
func NewFactoryWithRegistry(registry Registry) connector.Factory { return &factory{Registry: registry} }

func (*factory) Type() component.Type { return component.MustNewType("shard") }
func (*factory) CreateDefaultConfig() component.Config {
	cfg := new(Config)
	cfg.Strategy.Type = "label"
	cfg.Fallback = "reject"
	cfg.Parallelism = 4
	cfg.MaxItems = 100000

	const defaultMaxBytes = 64 << 20

	cfg.MaxBytes = defaultMaxBytes

	return cfg
}

// CreateConnector adapts unqualified pipeline IDs for callers using the
// single-target-per-signal API. Service assembly passes full IDs instead.
func (f *factory) CreateConnector(
	ctx context.Context, settings component.Settings, raw component.Config, targets map[qdata.Signal]pipeline.Handler,
) (connector.Connector, error) {
	named := make(map[string]pipeline.Handler, len(targets))
	for signal, target := range targets {
		name := map[qdata.Signal]string{qdata.SignalMetrics: "metrics", qdata.SignalLogs: "logs"}[signal]
		if name == "" {
			return nil, fmt.Errorf("%w: unsupported signal %s", errConfig, signal)
		}

		named[name] = target
	}

	return f.CreateNamedConnector(ctx, settings, raw, named)
}

func (f *factory) CreateNamedConnector(
	_ context.Context, _ component.Settings, raw component.Config, targets map[string]pipeline.Handler,
) (connector.Connector, error) {
	cfg, ok := raw.(*Config)
	if !ok || cfg == nil || cfg.Parallelism <= 0 || cfg.MaxItems <= 0 || cfg.MaxBytes <= 0 || cfg.MaxReadBytes < 0 {
		return nil, errConfig
	}

	signal, err := targetSignal(targets)
	if err != nil {
		return nil, err
	}

	executor := &Executor{
		Base: dispatcher.Base{}, cfg: *cfg, signal: signal, targets: maps.Clone(targets),
		names:    slices.Sorted(maps.Keys(targets)),
		strategy: f.Strategies[cfg.Strategy.Type], policy: f.Policies[cfg.Fallback],
	}

	err = executor.configure()
	if err != nil {
		return nil, err
	}

	return executor, nil
}

func targetSignal(targets map[string]pipeline.Handler) (qdata.Signal, error) {
	signal := qdata.SignalUnspecified

	for name, target := range targets {
		kind, _, _ := strings.Cut(name, "/")

		current := map[string]qdata.Signal{"metrics": qdata.SignalMetrics, "logs": qdata.SignalLogs}[kind]
		if target == nil || current == qdata.SignalUnspecified || signal != qdata.SignalUnspecified && current != signal {
			return signal, fmt.Errorf("%w: incompatible target %q", errConfig, name)
		}

		signal = current
	}

	if signal == qdata.SignalUnspecified {
		return signal, fmt.Errorf("%w: no targets", errConfig)
	}

	return signal, nil
}

// ValidateInput rejects cross-signal sharding at assembly time.
func (e *Executor) ValidateInput(signal qdata.Signal) error {
	if signal != e.signal {
		return fmt.Errorf("%w: input %s does not match targets %s", errConfig, signal, e.signal)
	}

	return nil
}

func (e *Executor) configure() error {
	route := e.cfg.Strategy
	if route.Type == "label" {
		if route.Label == "" || len(route.Routes) == 0 {
			return fmt.Errorf("%w: missing label or routes", errConfig)
		}

		for value, target := range route.Routes {
			if value == "" || e.targets[target] == nil {
				return fmt.Errorf("%w: invalid route %q to %q", errConfig, value, target)
			}
		}

		route.Routes = maps.Clone(route.Routes)
		e.strategy = route
	}

	if e.strategy == nil {
		return fmt.Errorf("%w: unknown strategy %q", errConfig, route.Type)
	}

	return e.configureFallback()
}

func (e *Executor) configureFallback() error {
	switch e.cfg.Fallback {
	case "reject", "fan_out":
		e.policy = builtinPolicy(e.cfg)
	case "default_shard":
		if e.targets[e.cfg.DefaultShard] == nil {
			return fmt.Errorf("%w: invalid default shard", errConfig)
		}

		e.policy = builtinPolicy(e.cfg)
	default:
		if e.policy == nil {
			return fmt.Errorf("%w: unknown policy %q", errConfig, e.cfg.Fallback)
		}
	}

	return nil
}
