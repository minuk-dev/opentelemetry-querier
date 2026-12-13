package oauthauthextension

import (
	"errors"
	"net/url"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/extension/jwtauthextension"
)

// Config supports RFC 9068 JWTs or opaque tokens via introspection.
type Config struct {
	JWT           *jwtauthextension.Config `mapstructure:"jwt"`
	Introspection *IntrospectionConfig     `mapstructure:"introspection"`
}

// IntrospectionConfig describes the trusted OAuth token endpoint and resource.
type IntrospectionConfig struct {
	Endpoint         string        `mapstructure:"endpoint"`
	Issuer           string        `mapstructure:"issuer"`
	Audience         string        `mapstructure:"audience"`
	TenantClaim      string        `mapstructure:"tenant_claim"`
	ClientID         string        `mapstructure:"client_id"`
	ClientSecretFile string        `mapstructure:"client_secret_file"`
	Timeout          time.Duration `mapstructure:"timeout"`
}

const (
	introspectionDefaultTimeout = 3 * time.Second
	introspectionMaxTimeout     = 30 * time.Second
)

var (
	errOAuthTokenMode            = errors.New("configure one OAuth token mode")
	errIntrospectionEndpoint     = errors.New("introspection requires an HTTPS endpoint without credentials")
	errIntrospectionConfig       = errors.New("introspection requires issuer, audience, tenant claim and credentials")
	errIntrospectionTimeout      = errors.New("introspection timeout must be at most 30s")
	errIntrospectionClientSecret = errors.New("introspection client secret is empty")
)

func (cfg *IntrospectionConfig) validateEndpoint() error {
	endpoint, err := url.Parse(cfg.Endpoint)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" || endpoint.User != nil {
		return errIntrospectionEndpoint
	}

	return nil
}

func (cfg *IntrospectionConfig) prepare() error {
	err := cfg.validateEndpoint()
	if err != nil {
		return err
	}

	if cfg.Issuer == "" || cfg.Audience == "" || cfg.TenantClaim == "" ||
		cfg.ClientID == "" || cfg.ClientSecretFile == "" {
		return errIntrospectionConfig
	}

	if cfg.Timeout == 0 {
		cfg.Timeout = introspectionDefaultTimeout
	}

	if cfg.Timeout < 0 || cfg.Timeout > introspectionMaxTimeout {
		return errIntrospectionTimeout
	}

	return nil
}
