package gatewayauthextension

import "errors"

// Config trusts assertions authenticated by a dedicated gateway secret.
type Config struct {
	Authority  string `mapstructure:"authority"`
	SecretFile string `mapstructure:"secret_file"`
}

const minGatewaySecretBytes = 32

var (
	errConfig            = errors.New("gateway identity requires authority and secret_file")
	errGatewaySecretSize = errors.New("gateway identity secret must be at least 32 bytes")
)

func (cfg Config) validate() error {
	if cfg.Authority == "" || cfg.SecretFile == "" {
		return errConfig
	}

	return nil
}
