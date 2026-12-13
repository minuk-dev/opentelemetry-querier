package jwtauthextension

import (
	"errors"
	"slices"
)

// Config describes one issuer and resource, with an RSA key or JWKS.
type Config struct {
	Issuer        string   `mapstructure:"issuer"`
	Audience      string   `mapstructure:"audience"`
	Algorithms    []string `mapstructure:"algorithms"`
	PublicKeyFile string   `mapstructure:"public_key_file"`
	JWKSURL       string   `mapstructure:"jwks_url"`
	TenantClaim   string   `mapstructure:"tenant_claim"`
	GroupClaim    string   `mapstructure:"group_claim"`
	RoleClaim     string   `mapstructure:"role_claim"`
}

var (
	errJWTConfig    = errors.New("JWT requires an issuer, audience, algorithm, tenant claim and key source")
	errJWTAlgorithm = errors.New("unsupported JWT algorithm")
)

func validateJWTConfig(cfg Config) error {
	if cfg.Issuer == "" || cfg.Audience == "" || len(cfg.Algorithms) == 0 || cfg.TenantClaim == "" ||
		(cfg.PublicKeyFile == "") == (cfg.JWKSURL == "") {
		return errJWTConfig
	}

	for _, algorithm := range cfg.Algorithms {
		if !slices.Contains([]string{"RS256", "RS384", "RS512"}, algorithm) {
			return errJWTAlgorithm
		}
	}

	return nil
}
