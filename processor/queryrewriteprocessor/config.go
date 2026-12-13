package queryrewriteprocessor

// EnforceLabel is a statically-configured matcher to inject into every query.
type EnforceLabel struct {
	Name string `mapstructure:"name"`
	// Value is a static value; ignored when FromTenant is true.
	Value string `mapstructure:"value"`
	// FromTenant uses the resolved tenant id as the matcher value.
	FromTenant bool `mapstructure:"from_tenant"`
}

// Config configures static enforcement.
type Config struct {
	EnforceLabels []EnforceLabel `mapstructure:"enforce_labels"`
}
