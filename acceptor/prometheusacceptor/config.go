package prometheusacceptor

// Config configures the Prometheus acceptor.
type Config struct {
	// Endpoint is the HTTP listen address.
	Endpoint string `mapstructure:"endpoint"`
}

// DefaultEndpoint is the default HTTP listen address (the canonical Prometheus
// port). Override it when a real Prometheus already listens on 9090.
const DefaultEndpoint = "0.0.0.0:9090"

func (cfg *Config) applyDefaults() {
	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}
}
