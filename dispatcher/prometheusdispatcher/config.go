package prometheusdispatcher

import (
	"errors"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
)

// Config configures the upstream Prometheus.
type Config struct {
	MaxResponseBytes int64 `mapstructure:"max_response_bytes"`
	MaxSeries        int   `mapstructure:"max_series"`
	MaxSamples       int   `mapstructure:"max_samples"`
	// Endpoint is the upstream base URL, e.g. http://localhost:9090.
	Endpoint string `mapstructure:"endpoint"`
	// TenantHeader is the header used to forward the resolved tenant id.
	TenantHeader string `mapstructure:"tenant_header"`
	// Timeout bounds each upstream request; defaults to 30s.
	Timeout time.Duration `mapstructure:"timeout"`
}

// DefaultTenantHeader is forwarded to the upstream to scope multi-tenant reads.
const DefaultTenantHeader = "X-Scope-OrgID"

// defaultTimeout bounds each upstream request when the config leaves it unset.
const defaultTimeout = 30 * time.Second

// maxResponseBytes bounds the decoded body before JSON parsing.
const maxResponseBytes = dispatcher.MaxResponseBytes

var errResultLimits = errors.New("result counts must be non-negative and max_response_bytes must not exceed 16 MiB")

func (cfg *Config) validateLimits() error {
	if cfg.MaxSeries < 0 || cfg.MaxSamples < 0 || cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes > maxResponseBytes {
		return errResultLimits
	}

	return nil
}

func (cfg *Config) applyDefaults() {
	if cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes > maxResponseBytes {
		cfg.MaxResponseBytes = 0
	}

	if cfg.TenantHeader == "" {
		cfg.TenantHeader = DefaultTenantHeader
	}

	if cfg.Timeout == 0 {
		cfg.Timeout = defaultTimeout
	}
}
