package elasticsearchacceptor

// Config configures the Elasticsearch acceptor.
type Config struct {
	// Endpoint is the HTTP listen address.
	Endpoint string `mapstructure:"endpoint"`
}

// DefaultEndpoint is the default HTTP listen address (the canonical
// Elasticsearch port).
const DefaultEndpoint = "0.0.0.0:9200"

func (cfg *Config) applyDefaults() {
	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}
}
