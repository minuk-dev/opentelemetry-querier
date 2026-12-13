package lokidispatcher

import (
	"errors"
	"fmt"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
)

// Config configures the upstream Loki.
type Config struct {
	MaxResponseBytes int64 `mapstructure:"max_response_bytes"`
	MaxSeries        int   `mapstructure:"max_series"`
	MaxSamples       int   `mapstructure:"max_samples"`
	MaxRecords       int   `mapstructure:"max_records"`
	// Endpoint is the upstream base URL, e.g. http://localhost:3100.
	Endpoint string `mapstructure:"endpoint"`
	// TenantHeader is the header used to forward the resolved tenant id.
	TenantHeader string `mapstructure:"tenant_header"`
	// Timeout bounds each upstream request; defaults to 30s.
	Timeout time.Duration `mapstructure:"timeout"`
	// Limit caps the number of log entries returned; defaults to 100.
	Limit int `mapstructure:"limit"`
	// Direction is the scan direction, "forward" or "backward"; defaults to
	// "backward".
	Direction string `mapstructure:"direction"`
}

// Scan directions accepted by Loki.
const (
	directionForward  = "forward"
	directionBackward = "backward"
)

// DefaultEndpoint is the upstream base URL when the config leaves it unset.
const DefaultEndpoint = "http://localhost:3100"

// DefaultTenantHeader is forwarded to the upstream to scope multi-tenant reads;
// Loki reads the tenant id from this header.
const DefaultTenantHeader = "X-Scope-OrgID"

// DefaultLimit bounds the number of log entries requested when unset.
const DefaultLimit = 100

// DefaultDirection is the scan direction Loki uses when unset; "backward"
// returns the most recent lines first, matching Loki's own default.
const DefaultDirection = directionBackward

// defaultTimeout bounds each upstream request when the config leaves it unset.
const defaultTimeout = 30 * time.Second

// maxResponseBytes bounds the decoded body before JSON parsing.
const maxResponseBytes = dispatcher.MaxResponseBytes

var (
	// errInvalidDirection is returned for a direction other than forward/backward.
	errInvalidDirection = errors.New("lokidispatcher: direction must be \"forward\" or \"backward\"")
	// errNegativeLimit is returned for a negative limit.
	errNegativeLimit = errors.New("lokidispatcher: limit must not be negative")
)

var errResultLimits = errors.New("result counts must be non-negative and max_response_bytes must not exceed 16 MiB")

func (cfg *Config) validateLimits() error {
	if cfg.MaxSeries < 0 || cfg.MaxSamples < 0 || cfg.MaxRecords < 0 ||
		cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes > maxResponseBytes {
		return errResultLimits
	}

	return nil
}

// Validate rejects a config that would make every query fail at runtime: an
// unrecognized scan direction, or a negative limit. It is called by the factory
// so misconfiguration fails at startup, not per query. An empty direction is
// allowed (New defaults it).
func Validate(cfg Config) error {
	switch cfg.Direction {
	case "", directionForward, directionBackward:
	default:
		return fmt.Errorf("%w: got %q", errInvalidDirection, cfg.Direction)
	}

	if cfg.Limit < 0 {
		return fmt.Errorf("%w: got %d", errNegativeLimit, cfg.Limit)
	}

	return nil
}

func (cfg *Config) applyDefaults() {
	if cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes > maxResponseBytes {
		cfg.MaxResponseBytes = 0
	}

	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}

	if cfg.TenantHeader == "" {
		cfg.TenantHeader = DefaultTenantHeader
	}

	if cfg.Timeout == 0 {
		cfg.Timeout = defaultTimeout
	}

	if cfg.Limit == 0 {
		cfg.Limit = DefaultLimit
	}

	if cfg.Direction == "" {
		cfg.Direction = DefaultDirection
	}
}
