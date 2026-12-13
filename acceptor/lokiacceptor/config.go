package lokiacceptor

// Config configures the Loki acceptor.
type Config struct {
	// Endpoint is the HTTP listen address.
	Endpoint string `mapstructure:"endpoint"`
}

// DefaultEndpoint is the default HTTP listen address (the canonical Loki port).
const DefaultEndpoint = "0.0.0.0:3100"

func (cfg *Config) applyDefaults() {
	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}
}
