package querier

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/go-viper/mapstructure/v2"
	"gopkg.in/yaml.v3"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

var (
	errNilConfig              = errors.New("querier: nil configuration")
	errAmbiguousConnector     = errors.New("querier: ambiguous connector ID")
	errDuplicateReference     = errors.New("use distinct IDs within one pipeline")
	errNotConfigured          = errors.New("named component is not configured")
	errUnknownCircuitBackend  = errors.New("backend_circuit_breakers references unknown dispatcher")
	errRetryUnknownDispatcher = errors.New("backend_retries references unknown dispatcher")
	errNegativeQueryTimeout   = errors.New("query_timeout must be non-negative")
	// errEmptyPipelines is returned when no pipelines are configured.
	errEmptyPipelines = errors.New("querier: service.pipelines is empty")
	// errNoAcceptors is returned when a pipeline lists no acceptors.
	errNoAcceptors = errors.New("querier: pipeline has no acceptors")
	// errDispatcherCount is returned when a pipeline does not list exactly one dispatcher.
	errDispatcherCount = errors.New("querier: pipeline must list exactly one dispatcher")
	// errInvalidPipelineSignal is returned when a pipeline id's type does not name a signal.
	errInvalidPipelineSignal = errors.New("querier: pipeline id type must name a signal")
)

// Config is the runtime configuration, mirroring the collector layout: component
// instances are declared under acceptors / processors / dispatchers keyed by
// component ID ("type" or "type/name"), and wired into named pipelines under
// service. Each component's settings are captured as a raw map and decoded
// against its factory's default config during Build.
//
// Like the collector's confmap, the config is loaded by parsing YAML into an
// untyped tree and then structurally decoding it with mapstructure, so keys use
// mapstructure tags (snake_case) throughout.
type Config struct {
	Extensions  map[string]map[string]any `mapstructure:"extensions"`
	Acceptors   map[string]map[string]any `mapstructure:"acceptors"`
	Processors  map[string]map[string]any `mapstructure:"processors"`
	Dispatchers map[string]map[string]any `mapstructure:"dispatchers"`
	Connectors  map[string]map[string]any `mapstructure:"connectors"`
	Service     ServiceConfig             `mapstructure:"service"`
}

// ServiceConfig lists the pipelines to run, keyed by a signal-typed pipeline ID
// ("<signal>" or "<signal>/<name>", e.g. "metrics" or "logs/cross"), mirroring
// the opentelemetry-collector. The type token names the signal the pipeline
// carries (metrics/logs/traces/profiles).
type ServiceConfig struct {
	SharedQuota     *SharedQuotaConfig                `mapstructure:"shared_quota"`
	Telemetry       bool                              `mapstructure:"telemetry"`
	Concurrency     pipeline.ConcurrencyConfig        `mapstructure:"concurrency"`
	Extensions      []string                          `mapstructure:"extensions"`
	BackendBreakers map[string]pipeline.CircuitConfig `mapstructure:"backend_circuit_breakers"`
	BackendRetries  map[string]pipeline.RetryConfig   `mapstructure:"backend_retries"`
	Pipelines       map[string]PipelineConfig         `mapstructure:"pipelines"`
}

// PipelineConfig references component instances by ID, defining processor order.
type PipelineConfig struct {
	AuthorizationAudit bool                `mapstructure:"authorization_audit"`
	QueryBudget        pipeline.CostBudget `mapstructure:"query_budget"`
	QueryTimeout       time.Duration       `mapstructure:"query_timeout"`
	Acceptors          []string            `mapstructure:"acceptors"`
	Processors         []string            `mapstructure:"processors"`
	Dispatchers        []string            `mapstructure:"dispatchers"`
}

// SharedQuotaConfig enforces a verified tenant quota and a deployment quota together.
type SharedQuotaConfig struct {
	RedisURLFile string        `mapstructure:"redis_url_file"`
	Namespace    string        `mapstructure:"namespace"`
	Timeout      time.Duration `mapstructure:"timeout"`
	Tenant       QuotaBucket   `mapstructure:"tenant"`
	Deployment   QuotaBucket   `mapstructure:"deployment"`
}

// QuotaBucket configures a token bucket in queries per second.
type QuotaBucket struct {
	Rate  float64 `mapstructure:"rate"`
	Burst int     `mapstructure:"burst"`
}

var quotaNamespace = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

const sharedQuotaTimeout = 250 * time.Millisecond

var (
	errSharedQuotaConfig = errors.New("shared quota requires a valid namespace and timeout up to 5s")
	errSharedQuotaBucket = errors.New("shared quota rate must be in 0.001–1000000 with a burst in 1–1000000")
)

func (cfg *SharedQuotaConfig) prepare() error {
	if cfg.Timeout == 0 {
		cfg.Timeout = sharedQuotaTimeout
	}

	if cfg.Timeout < 0 || cfg.Timeout > 5*time.Second || !quotaNamespace.MatchString(cfg.Namespace) {
		return errSharedQuotaConfig
	}

	for _, bucket := range []QuotaBucket{cfg.Tenant, cfg.Deployment} {
		if !bucket.valid() {
			return errSharedQuotaBucket
		}
	}

	return nil
}

func (bucket QuotaBucket) valid() bool {
	return !math.IsNaN(bucket.Rate) && bucket.Rate >= 0.001 && bucket.Rate <= 1_000_000 &&
		bucket.Burst >= 1 && bucket.Burst <= 1_000_000
}

// LoadConfig reads a YAML config file and structurally decodes it.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("querier: read config %s: %w", path, err)
	}

	var tree map[string]any

	err = yaml.Unmarshal(data, &tree)
	if err != nil {
		return nil, fmt.Errorf("querier: parse config %s: %w", path, err)
	}

	cfg := new(Config)

	err = decodeStrict(tree, cfg)
	if err != nil {
		return nil, fmt.Errorf("querier: decode config %s: %w", path, err)
	}

	err = cfg.validate()
	if err != nil {
		return nil, err
	}

	return cfg, nil
}

func (c *Config) validate() error {
	if c == nil {
		return errNilConfig
	}

	if len(c.Service.Pipelines) == 0 {
		return errEmptyPipelines
	}

	for id := range c.Connectors {
		if _, ok := c.Acceptors[id]; ok {
			return fmt.Errorf("%w %q also declared as acceptor", errAmbiguousConnector, id)
		}

		if _, ok := c.Dispatchers[id]; ok {
			return fmt.Errorf("%w %q also declared as dispatcher", errAmbiguousConnector, id)
		}
	}

	err := c.validateBackends()
	if err != nil {
		return err
	}

	for name, pipe := range c.Service.Pipelines {
		err := c.validatePipeline(name, pipe)
		if err != nil {
			return fmt.Errorf("pipeline %q: %w", name, err)
		}
	}

	return nil
}

func (c *Config) validatePipeline(name string, pipe PipelineConfig) error {
	_, err := pipelineSignal(name)
	if err != nil {
		return err
	}

	if pipe.QueryTimeout < 0 {
		return errNegativeQueryTimeout
	}

	err = pipe.QueryBudget.Validate()
	if err != nil {
		return fmt.Errorf("query budget: %w", err)
	}

	if len(pipe.Acceptors) == 0 {
		return errNoAcceptors
	}

	if len(pipe.Dispatchers) != 1 {
		return errDispatcherCount
	}

	err = validateReferences("acceptor", pipe.Acceptors, c.Acceptors, c.Connectors)
	if err != nil {
		return err
	}

	err = validateReferences("processor", pipe.Processors, c.Processors, nil)
	if err != nil {
		return err
	}

	return validateReferences("dispatcher", pipe.Dispatchers, c.Dispatchers, c.Connectors)
}

// Bare types may use factory defaults. Named instances must resolve exactly
// so a typo cannot silently discard a configured policy or endpoint.
func validateReferences(kind string, refs []string, components, connectors map[string]map[string]any) error {
	seen := make(map[component.ID]struct{}, len(refs))
	for _, ref := range refs {
		id, err := parseID(ref)
		if err != nil {
			return fmt.Errorf("%s %q: %w", kind, ref, err)
		}

		if _, ok := seen[id]; ok {
			return fmt.Errorf("duplicate %s %q: %w", kind, ref, errDuplicateReference)
		}

		seen[id] = struct{}{}
		_, configured := components[ref]

		_, connector := connectors[ref]
		if id.Name() != "" && !configured && !connector {
			return fmt.Errorf("%s %q: %w", kind, ref, errNotConfigured)
		}
	}

	return nil
}

func (c *Config) validateBackends() error {
	for id, breaker := range c.Service.BackendBreakers {
		if _, exists := c.Dispatchers[id]; !exists {
			return fmt.Errorf("%w %q", errUnknownCircuitBackend, id)
		}

		err := breaker.Validate()
		if err != nil {
			return fmt.Errorf("dispatcher %q: %w", id, err)
		}
	}

	for id, retry := range c.Service.BackendRetries {
		if _, exists := c.Dispatchers[id]; !exists {
			return fmt.Errorf("%w %q", errRetryUnknownDispatcher, id)
		}

		err := retry.Validate()
		if err != nil {
			return fmt.Errorf("dispatcher %q: %w", id, err)
		}
	}

	return nil
}

// pipelineSignal parses a signal-typed pipeline id ("<signal>" or
// "<signal>/<name>") and returns the signal named by its type token. The spans
// signal uses the conventional "traces" token (opentelemetry-collector parlance).
func pipelineSignal(idStr string) (qdata.Signal, error) {
	id, err := parseID(idStr)
	if err != nil {
		return qdata.SignalUnspecified, err
	}

	signal, ok := map[string]qdata.Signal{
		"metrics":  qdata.SignalMetrics,
		"logs":     qdata.SignalLogs,
		"traces":   qdata.SignalSpans,
		"profiles": qdata.SignalProfiles,
	}[id.Type().String()]
	if !ok {
		return qdata.SignalUnspecified,
			fmt.Errorf("%w: %q (want metrics/logs/traces/profiles)", errInvalidPipelineSignal, idStr)
	}

	return signal, nil
}

// decodeStrict decodes an untyped tree into out with mapstructure, rejecting
// unknown keys and converting duration strings (e.g. "30s").
func decodeStrict(input, out any) error {
	decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
		Result:      out,
		ErrorUnused: true,
		TagName:     "mapstructure",
		DecodeHook:  mapstructure.StringToTimeDurationHookFunc(),
	})
	if err != nil {
		return fmt.Errorf("querier: build decoder: %w", err)
	}

	err = decoder.Decode(input)
	if err != nil {
		return fmt.Errorf("querier: decode: %w", err)
	}

	return nil
}

// parseID parses a component ID string ("type" or "type/name").
func parseID(idStr string) (component.ID, error) {
	var id component.ID

	err := id.UnmarshalText([]byte(idStr))
	if err != nil {
		return component.ID{}, fmt.Errorf("querier: %w", err)
	}

	return id, nil
}
