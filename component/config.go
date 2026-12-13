package component

import "fmt"

// Config is the marker type for a component's configuration, matching
// component.Config. Concrete configs are plain structs decoded from the config.
type Config any

// Validator is optionally implemented by a Config to validate itself after
// decoding (cf. the collector's xconfmap.Validator).
type Validator interface {
	Validate() error
}

// ValidateConfig runs Config.Validate if implemented.
func ValidateConfig(cfg Config) error {
	validator, ok := cfg.(Validator)
	if !ok {
		return nil
	}

	err := validator.Validate()
	if err != nil {
		return fmt.Errorf("component: validate config: %w", err)
	}

	return nil
}
