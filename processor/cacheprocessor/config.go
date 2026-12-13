package cacheprocessor

import (
	"errors"
	"time"
)

// Config bounds the cache and optionally selects additional key dimensions.
type Config struct {
	RequireVerifiedIdentity bool          `mapstructure:"require_verified_identity"`
	TTL                     time.Duration `mapstructure:"ttl"`
	MaxEntryBytes           int           `mapstructure:"max_entry_bytes"`
	MaxBytes                int           `mapstructure:"max_bytes"`
	Key                     string        `mapstructure:"key"`
}

var errCacheBounds = errors.New("cache requires positive ttl and max_bytes and nonnegative max_entry_bytes")

func (cfg Config) validate() error {
	if cfg.TTL <= 0 || cfg.MaxBytes <= 0 || cfg.MaxEntryBytes < 0 {
		return errCacheBounds
	}

	return nil
}
