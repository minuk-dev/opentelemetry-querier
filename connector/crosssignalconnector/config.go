package crosssignalconnector

import "errors"

// Config configures cross-signal result size.
type Config struct {
	MaxRows int `mapstructure:"max_rows"`
}

// errInvalidConfig is returned when the factory receives an unexpected config type.
var errMaxRows = errors.New("crosssignalconnector max_rows must be between 0 and 10000")

func (cfg Config) validate() error {
	if cfg.MaxRows < 0 || cfg.MaxRows > maxJoinRows {
		return errMaxRows
	}

	return nil
}
