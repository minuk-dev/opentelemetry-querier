package pipeline

import (
	"fmt"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

// ValidateLogOptions lets a connector check every selected backend before fan-out.
func (p *Pipeline) ValidateLogOptions(options *qdata.LogOptions) error {
	validator, ok := backend(p.Dispatcher).(interface {
		ValidateLogOptions(options *qdata.LogOptions) error
	})
	if ok {
		err := validator.ValidateLogOptions(options)
		if err != nil {
			return fmt.Errorf("pipeline %q: %w", p.Name, err)
		}
	}

	return nil
}
