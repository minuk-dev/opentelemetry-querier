package responsefilterprocessor

// Config configures response reshaping.
type Config struct {
	// DropLabels are attribute keys removed from every returned series/record.
	DropLabels []string `mapstructure:"drop_labels"`
	// MaskLabels are attribute keys whose values are replaced with MaskWith.
	MaskLabels []string `mapstructure:"mask_labels"`
	// MaskWith is the replacement value for masked attributes.
	MaskWith string `mapstructure:"mask_with"`
	// WarnCounterWithoutRate emits a feedback notification when a raw cumulative
	// counter is returned (spec: warn that data reflects raw counts).
	WarnCounterWithoutRate bool `mapstructure:"warn_counter_without_rate"`
}

func (cfg *Config) applyDefaults() {
	if cfg.MaskWith == "" {
		cfg.MaskWith = "***"
	}
}
