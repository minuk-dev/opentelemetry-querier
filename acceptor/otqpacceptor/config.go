package otqpacceptor

// Config configures the OTQP acceptor. An empty endpoint disables that transport.
type Config struct {
	GRPCEndpoint string `mapstructure:"grpc_endpoint"`
	HTTPEndpoint string `mapstructure:"http_endpoint"`
}

// Default OTQP endpoints, mirroring OTLP's 4317 (gRPC) / 4318 (HTTP) with a "27"
// query twist.
const (
	DefaultGRPCEndpoint = "0.0.0.0:4327"
	DefaultHTTPEndpoint = "0.0.0.0:4328"
)

func (cfg *Config) applyDefaults() {
	if cfg.GRPCEndpoint == "" && cfg.HTTPEndpoint == "" {
		cfg.GRPCEndpoint = DefaultGRPCEndpoint
		cfg.HTTPEndpoint = DefaultHTTPEndpoint
	}
}
