package pipeline_test

import (
	"context"
	"errors"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/stretchr/testify/require"
)

type stoppingProcessor struct {
	processor.Base

	stop func() error
}

func (s stoppingProcessor) Shutdown(context.Context) error { return s.stop() }

type stoppingDispatcher struct {
	stubDispatcher

	stop func() error
}

func (s *stoppingDispatcher) Shutdown(context.Context) error { return s.stop() }
func TestShutdownFailures(t *testing.T) {
	t.Parallel()

	for name, cause := range map[string]error{
		"success": nil, "processor": context.DeadlineExceeded, "combined": context.Canceled,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var trace []string

			stop := func(label string, err error) func() error {
				return func() error {
					trace = append(trace, label)

					return err
				}
			}

			var backendErr error
			if errors.Is(cause, context.Canceled) {
				backendErr = context.DeadlineExceeded
			}

			pipe := pipeline.New("logs", []processor.Processor{
				stoppingProcessor{Base: processor.Base{}, stop: stop("first", cause)},
				stoppingProcessor{Base: processor.Base{}, stop: stop("second", nil)},
			}, &stoppingDispatcher{
				stubDispatcher: stubDispatcher{Base: dispatcher.Base{}, result: nil}, stop: stop("backend", backendErr),
			})
			err := pipe.Shutdown(t.Context())
			require.ErrorIs(t, err, cause)

			if backendErr != nil {
				require.ErrorIs(t, err, backendErr)
			}

			require.Equal(t, []string{"first", "second", "backend"}, trace)
		})
	}
}
