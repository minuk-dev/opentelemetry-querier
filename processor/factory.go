package processor

import (
	"context"
	"errors"
	"fmt"

	"github.com/minuk-dev/opentelemetry-querier/component"
)

// errDuplicateFactory is returned when two factories share a type.
var errDuplicateFactory = errors.New("processor: duplicate factory type")

// Factory creates Processors of a single type (cf. processor.Factory).
type Factory interface {
	component.Factory

	// CreateProcessor builds a processor instance from its config.
	CreateProcessor(ctx context.Context, set component.Settings, cfg component.Config) (Processor, error)
}

// CreateProcessorFunc is the function form of Factory.CreateProcessor.
type CreateProcessorFunc func(
	ctx context.Context,
	set component.Settings,
	cfg component.Config,
) (Processor, error)

type factory struct {
	typ           component.Type
	defaultConfig func() component.Config
	createFunc    CreateProcessorFunc
}

func (f *factory) Type() component.Type { return f.typ }

func (f *factory) CreateDefaultConfig() component.Config { return f.defaultConfig() }

func (f *factory) CreateProcessor(
	ctx context.Context,
	set component.Settings,
	cfg component.Config,
) (Processor, error) {
	return f.createFunc(ctx, set, cfg)
}

// NewFactory assembles a processor Factory.
func NewFactory(typ component.Type, defaultConfig func() component.Config, create CreateProcessorFunc) Factory {
	return &factory{typ: typ, defaultConfig: defaultConfig, createFunc: create}
}

// MakeFactoryMap indexes factories by type, erroring on duplicates.
func MakeFactoryMap(factories ...Factory) (map[component.Type]Factory, error) {
	out := make(map[component.Type]Factory, len(factories))

	for _, f := range factories {
		if _, dup := out[f.Type()]; dup {
			return nil, fmt.Errorf("%w %q", errDuplicateFactory, f.Type())
		}

		out[f.Type()] = f
	}

	return out, nil
}
