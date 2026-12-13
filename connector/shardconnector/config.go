package shardconnector

import "errors"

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

var errConfig = errors.New("invalid shard connector configuration")

func (cfg Config) validate() error {
	if cfg.Parallelism <= 0 || cfg.MaxItems <= 0 || cfg.MaxBytes <= 0 || cfg.MaxReadBytes < 0 {
		return errConfig
	}

	return nil
}
