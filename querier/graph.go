package querier

import (
	"fmt"
	"maps"
	"slices"

	"github.com/minuk-dev/opentelemetry-querier/connector"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/processor"
)

// pipelineOrder visits shared downstream pipelines once, before their callers.
// Traversing sorted IDs also makes startup and rollback reproducible across runs.
func pipelineOrder(cfg *Config) ([]string, map[string][]string, error) {
	pipes := cfg.Service.Pipelines
	names := slices.Sorted(maps.Keys(pipes))
	targets := connectorTargets(cfg, names)

	var order []string

	visiting := map[string]bool{}

	var visit func(string) error

	visit = func(name string) error {
		if active, seen := visiting[name]; seen {
			if active {
				return fmt.Errorf("%w at %q", errPipelineCycle, name)
			}

			return nil
		}

		visiting[name] = true
		if len(pipes[name].Dispatchers) != 1 {
			return fmt.Errorf("%w: %q", errDispatcherCount, name)
		}

		for _, child := range targets[pipes[name].Dispatchers[0]] {
			err := visit(child)
			if err != nil {
				return fmt.Errorf("%s -> %w", name, err)
			}
		}

		visiting[name] = false
		order = append(order, name)

		return nil
	}
	for _, name := range names {
		err := visit(name)
		if err != nil {
			return nil, nil, err
		}
	}

	return order, targets, nil
}

func (svc *Service) buildPipeline(factories Factories, cfg *Config, name string,
	targets map[string][]string, built map[string]*pipeline.Pipeline) error {
	spec := cfg.Service.Pipelines[name]

	procs, err := svc.buildProcessors(factories, cfg, name, spec.Processors)
	if err != nil {
		return err
	}

	id := spec.Dispatchers[0]
	if !isConnectorID(cfg, id) {
		disp, err := svc.buildDispatcher(factories, cfg, id)
		if err != nil {
			return err
		}

		built[name] = pipeline.New(name, procs, disp)

		return nil
	}

	for _, proc := range procs {
		if _, ok := proc.(processor.DispatchProcessor); ok {
			return fmt.Errorf("%w: %q", errConnectorDispatchProcessor, name)
		}
	}

	handlers := map[string]pipeline.Handler{}
	for _, target := range targets[id] {
		handlers[target] = built[target]
	}

	conn, err := svc.buildConnector(factories, cfg, id, handlers)
	if err != nil {
		return err
	}

	err = validateInput(conn, name, id)
	if err != nil {
		return err
	}

	built[name] = pipeline.New(name, procs, conn)
	built[name].Connector = true

	return nil
}

func connectorTargets(cfg *Config, names []string) map[string][]string {
	targets := map[string][]string{}

	for _, name := range names {
		for _, source := range cfg.Service.Pipelines[name].Acceptors {
			if isConnectorID(cfg, source) {
				targets[source] = append(targets[source], name)
			}
		}
	}

	return targets
}

func validateInput(conn connector.Connector, name, id string) error {
	if validator, ok := conn.(connector.InputValidator); ok {
		signal, err := pipelineSignal(name)
		if err != nil {
			return err
		}

		err = validator.ValidateInput(signal)
		if err != nil {
			return fmt.Errorf("pipeline %q connector %q: %w", name, id, err)
		}
	}

	return nil
}
