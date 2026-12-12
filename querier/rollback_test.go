package querier //nolint:testpackage // Set up a partial service with instrumented lifecycle components.

import (
	"context"
	"errors"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/acceptor"
	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/require"
)

type startupProbe struct {
	processor.Base

	name    string
	failure string
	trace   *[]string
	cancel  context.CancelFunc
}

func (p startupProbe) Start(context.Context, component.Host) error {
	if p.cancel != nil {
		p.cancel()
	}

	if p.name == p.failure {
		return context.Canceled
	}

	return nil
}
func (p startupProbe) Shutdown(ctx context.Context) error {
	*p.trace = append(*p.trace, p.name)

	if ctx.Err() != nil {
		return context.Canceled
	}

	if p.name == "ext" {
		return context.DeadlineExceeded
	}

	return nil
}
func (startupProbe) Dispatch(context.Context, *qdata.Query) (*qdata.Result, error) {
	return &qdata.Result{}, nil
}
func TestStartupRollback(t *testing.T) {
	t.Parallel()

	for failure, want := range map[string][]string{
		"ext": nil, "dispatcher": {"ext"}, "front": {"back", "dispatcher", "ext"},
		"last": {"first", "front", "back", "dispatcher", "ext"},
	} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()

			var trace []string

			newProbe := func(name string) startupProbe {
				return startupProbe{Base: processor.Base{}, name: name, failure: failure, trace: &trace, cancel: nil}
			}
			svc := new(Service)
			svc.extensionOrder = []string{"ext"}
			svc.host = host{"ext": newProbe("ext")}
			processors := []processor.Processor{newProbe("front"), newProbe("back")}
			pipe := pipeline.New("metrics", processors, newProbe("dispatcher"))
			svc.pipelines = []*pipeline.Pipeline{pipe}
			svc.acceptors = []acceptor.Acceptor{newProbe("first"), newProbe("last")}
			err := svc.Start(t.Context())
			require.ErrorIs(t, err, context.Canceled)

			if failure != "ext" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}

			require.NoError(t, svc.Shutdown(t.Context()))

			if failure == "front" {
				require.NoError(t, pipe.Shutdown(t.Context()))
			}

			require.Equal(t, want, trace)
		})
	}
}

func TestStartupCancellation(t *testing.T) {
	t.Parallel()

	for stage, want := range map[string][]string{
		"before": nil, "dispatcher": {"dispatcher", "ext"}, "front": {"front", "back", "dispatcher", "ext"},
		"listener": {"listener", "front", "back", "dispatcher", "ext"},
	} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var trace []string

			probe := func(name string) startupProbe {
				part := startupProbe{Base: processor.Base{}, name: name, trace: &trace, cancel: nil, failure: ""}
				if name == stage {
					part.cancel = cancel
				}

				return part
			}
			svc := new(Service)
			svc.extensionOrder = []string{"ext"}
			svc.host = host{"ext": probe("ext")}
			processors := []processor.Processor{probe("front"), probe("back")}
			svc.pipelines = []*pipeline.Pipeline{pipeline.New("metrics", processors, probe("dispatcher"))}
			svc.acceptors = []acceptor.Acceptor{probe("listener")}

			if stage == "before" {
				cancel()
			}

			err := svc.Start(ctx)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, stage != "before", errors.Is(err, context.DeadlineExceeded))
			require.NoError(t, svc.Shutdown(t.Context()))
			require.Equal(t, want, trace)
		})
	}
}
