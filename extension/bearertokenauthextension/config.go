package bearertokenauthextension

import (
	"errors"
	"strings"
)

// Config binds all configured bearer tokens to one service identity.
type Config struct {
	Authority string   `mapstructure:"authority"`
	Principal string   `mapstructure:"principal"`
	Tenants   []string `mapstructure:"tenants"`
	Tokens    []string `mapstructure:"tokens"`
}

var errConfig = errors.New("bearertokenauth: authority, principal, tenants and nonempty tokens are required")

func (cfg *Config) validate() error {
	if cfg.Authority == "" || cfg.Principal == "" || len(cfg.Tenants) == 0 || len(cfg.Tokens) == 0 {
		return errConfig
	}

	for _, token := range cfg.Tokens {
		if token == "" || strings.ContainsAny(token, " \t\r\n") {
			return errConfig
		}
	}

	return nil
}
