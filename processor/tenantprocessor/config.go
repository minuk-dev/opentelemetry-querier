package tenantprocessor

// Config configures tenant resolution.
type Config struct {
	// Header is the request header carrying the tenant id.
	Header string `mapstructure:"header"`
	// Default is used when the header is absent; empty means no default.
	Default string `mapstructure:"default"`
	// Required rejects queries with no resolvable tenant.
	Required bool `mapstructure:"required"`
	// EnforceLabel, when set, registers an enforced equality matcher on this
	// label with the resolved tenant id, isolating the tenant's series.
	EnforceLabel string `mapstructure:"enforce_label"`
}

// DefaultHeader is the conventional multi-tenancy header in the Prometheus
// ecosystem.
const DefaultHeader = "X-Scope-OrgID"

func (cfg *Config) applyDefaults() {
	if cfg.Header == "" {
		cfg.Header = DefaultHeader
	}
}
