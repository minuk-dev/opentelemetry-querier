package elasticsearchdispatcher

import (
	"errors"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
)

// Config configures the upstream Elasticsearch.
type Config struct {
	MaxResponseBytes int64 `mapstructure:"max_response_bytes"`
	MaxRecords       int   `mapstructure:"max_records"`
	// Endpoint is the upstream base URL, e.g. http://localhost:9200.
	Endpoint string `mapstructure:"endpoint"`
	// Index is the index or index pattern to search; defaults to _all.
	Index string `mapstructure:"index"`
	// TimeField is the document field carrying the record timestamp.
	TimeField string `mapstructure:"time_field"`
	// Size caps the number of hits returned; defaults to 100.
	Size int `mapstructure:"size"`
	// Timeout bounds each upstream request; defaults to 30s.
	Timeout time.Duration `mapstructure:"timeout"`
	// Username and Password enable HTTP basic auth when set.
	Username string `mapstructure:"username"`
	Password string `mapstructure:"password"`
}

// DefaultEndpoint is the upstream base URL when the config leaves it unset.
const DefaultEndpoint = "http://localhost:9200"

// DefaultIndex is the index (or index pattern) searched when unset.
const DefaultIndex = "_all"

// DefaultTimeField is the document field carrying the record timestamp when the
// config leaves it unset; "@timestamp" is the Elastic Common Schema default.
const DefaultTimeField = "@timestamp"

// DefaultSize bounds the number of hits requested when unset.
const DefaultSize = 100

// defaultTimeout bounds each upstream request when the config leaves it unset.
const defaultTimeout = 30 * time.Second

// maxResponseBytes bounds the decoded body before JSON parsing.
const maxResponseBytes = dispatcher.MaxResponseBytes

var errResultLimits = errors.New("result counts must be non-negative and max_response_bytes must not exceed 16 MiB")

func (cfg *Config) applyDefaults() {
	if cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes > maxResponseBytes {
		cfg.MaxResponseBytes = 0
	}

	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}

	if cfg.Index == "" {
		cfg.Index = DefaultIndex
	}

	if cfg.TimeField == "" {
		cfg.TimeField = DefaultTimeField
	}

	if cfg.Size == 0 {
		cfg.Size = DefaultSize
	}

	if cfg.Timeout == 0 {
		cfg.Timeout = defaultTimeout
	}
}

func (cfg *Config) validateLimits() error {
	if cfg.MaxRecords < 0 || cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes > maxResponseBytes {
		return errResultLimits
	}

	return nil
}
