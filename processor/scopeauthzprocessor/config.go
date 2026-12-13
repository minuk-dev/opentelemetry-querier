package scopeauthzprocessor

import (
	"errors"
	"strings"
)

// Config declares the issuer and the scopes required for every query.
type Config struct {
	Issuer         string   `mapstructure:"issuer"`
	RequiredScopes []string `mapstructure:"required_scopes"`
}

var errConfig = errors.New("scopeauthz: issuer and nonempty required scopes are required")

func (cfg *Config) validate() error {
	if cfg.Issuer == "" || len(cfg.RequiredScopes) == 0 {
		return errConfig
	}

	for _, scope := range cfg.RequiredScopes {
		if scope == "" || strings.ContainsAny(scope, " \t\r\n") {
			return errConfig
		}
	}

	return nil
}
