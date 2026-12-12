package querier //nolint:testpackage // Set up a partial service with instrumented lifecycle components.

import (
	"context"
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
}

func (p startupProbe) Start(context.Context, component.Host) error {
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
				return startupProbe{Base: processor.Base{}, name: name, failure: failure, trace: &trace}
			}
			svc := new(Service)
			svc.extensionOrder = []string{"ext"}
			svc.host = host{"ext": newProbe("ext")}
			pipe := pipeline.New("metrics", []processor.Processor{newProbe("front"), newProbe("back")}, newProbe("dispatcher"))
			svc.pipelines = []*pipeline.Pipeline{pipe}
			svc.acceptors = []acceptor.Acceptor{newProbe("first"), newProbe("last")}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			err := svc.Start(ctx)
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
