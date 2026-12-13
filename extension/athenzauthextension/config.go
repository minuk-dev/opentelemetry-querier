package athenzauthextension

import (
	"errors"
	"net/url"
	"regexp"
	"time"
)

// Config verifies signed Athenz role tokens for a fixed tenant.
type Config struct {
	ZTSURL          string        `mapstructure:"zts_url"`
	Domain          string        `mapstructure:"domain"`
	Tenant          string        `mapstructure:"tenant"`
	RefreshInterval time.Duration `mapstructure:"refresh_interval"`
	MaxKeyAge       time.Duration `mapstructure:"max_key_age"`
}

const (
	defaultAthenzRefresh = 15 * time.Minute
	defaultAthenzMaxAge  = 45 * time.Minute
	maxAthenzKeyAge      = 24 * time.Hour
)

var athenzIdentifier = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,127}$`)

var (
	errAthenzEndpoint      = errors.New("athenz zts_url must be an HTTPS ZTS API URL")
	errAthenzIdentifier    = errors.New("invalid Athenz domain or tenant")
	errAthenzRefreshBounds = errors.New("athenz key age must be between the 1s minimum refresh interval and 24h")
)

func (cfg *Config) defaults() {
	if cfg.RefreshInterval == 0 {
		cfg.RefreshInterval = defaultAthenzRefresh
	}

	if cfg.MaxKeyAge == 0 {
		cfg.MaxKeyAge = defaultAthenzMaxAge
	}
}

func (cfg *Config) validate() error {
	endpoint, err := url.Parse(cfg.ZTSURL)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" ||
		endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return errAthenzEndpoint
	}

	return cfg.validateKeys()
}

func (cfg *Config) validateKeys() error {
	for _, id := range []string{cfg.Domain, cfg.Tenant} {
		if !athenzIdentifier.MatchString(id) {
			return errAthenzIdentifier
		}
	}

	if cfg.RefreshInterval < time.Second || cfg.MaxKeyAge < cfg.RefreshInterval ||
		cfg.MaxKeyAge > maxAthenzKeyAge {
		return errAthenzRefreshBounds
	}

	return nil
}
