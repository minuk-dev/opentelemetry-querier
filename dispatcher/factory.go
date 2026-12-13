package dispatcher

import (
	"context"
	"errors"
	"fmt"

	"github.com/minuk-dev/opentelemetry-querier/component"
)

// errDuplicateFactory is returned when two factories share a type.
var errDuplicateFactory = errors.New("dispatcher: duplicate factory type")

// Factory creates Dispatchers of a single type (cf. exporter.Factory).
type Factory interface {
	component.Factory

	// CreateDispatcher builds a dispatcher instance from its config.
	CreateDispatcher(ctx context.Context, set component.Settings, cfg component.Config) (Dispatcher, error)
}

// CreateDispatcherFunc is the function form of Factory.CreateDispatcher.
type CreateDispatcherFunc func(
	ctx context.Context,
	set component.Settings,
	cfg component.Config,
) (Dispatcher, error)

type factory struct {
	typ           component.Type
	defaultConfig func() component.Config
	createFunc    CreateDispatcherFunc
}

func (f *factory) Type() component.Type { return f.typ }

func (f *factory) CreateDefaultConfig() component.Config { return f.defaultConfig() }

func (f *factory) CreateDispatcher(
	ctx context.Context,
	set component.Settings,
	cfg component.Config,
) (Dispatcher, error) {
	return f.createFunc(ctx, set, cfg)
}

// NewFactory assembles a dispatcher Factory.
func NewFactory(typ component.Type, defaultConfig func() component.Config, create CreateDispatcherFunc) Factory {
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
