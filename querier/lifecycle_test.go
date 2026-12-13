package querier //nolint:testpackage // Observe service lifecycle hooks without binding real listeners.

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/stretchr/testify/require"
)

type lifecycleProbe struct {
	component.StartFunc
	component.ShutdownFunc
}

func serviceWithProbe(probe lifecycleProbe) *Service {
	svc := new(Service)
	svc.host = host{"probe": probe}
	svc.extensionOrder = []string{"probe"}

	return svc
}

func TestServiceSingleUse(t *testing.T) {
	t.Parallel()

	for name, started := range map[string]bool{"shutdown before start": false, "running": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var stops, resources int

			svc := serviceWithProbe(lifecycleProbe{StartFunc: nil, ShutdownFunc: func(context.Context) error {
				stops++

				return nil
			}})

			svc.stopTelemetry = func(context.Context) error {
				resources++

				return nil
			}
			if started {
				require.NoError(t, svc.Start(t.Context()))
				require.Error(t, svc.Start(t.Context()))
			}

			require.NoError(t, svc.Shutdown(t.Context()))
			require.NoError(t, svc.Shutdown(t.Context()))
			require.Equal(t, 1, stops)
			require.Equal(t, 1, resources)
			require.Error(t, svc.Start(t.Context()))
		})
	}
}

func TestServiceShutdownDuringStart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})

		var stops atomic.Int32

		svc := serviceWithProbe(lifecycleProbe{
			StartFunc: func(context.Context, component.Host) error {
				<-release

				return nil
			},
			ShutdownFunc: func(context.Context) error {
				stops.Add(1)

				return nil
			},
		})
		started := make(chan error, 1)

		go func() { started <- svc.Start(t.Context()) }()

		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		err := svc.Shutdown(ctx)
		early := stops.Load()

		close(release)
		require.NoError(t, <-started)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Zero(t, early)
		require.NoError(t, svc.Shutdown(t.Context()))
		require.EqualValues(t, 1, stops.Load())
	})
}

func TestServiceConcurrentShutdown(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})

		var stops atomic.Int32

		svc := serviceWithProbe(lifecycleProbe{StartFunc: nil, ShutdownFunc: func(context.Context) error {
			if stops.Add(1) == 1 {
				<-release
			}

			return context.Canceled
		}})
		require.NoError(t, svc.Start(t.Context()))

		results := make(chan error, 2)

		for range 2 {
			go func() { results <- svc.Shutdown(t.Context()) }()
		}

		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		err := svc.Shutdown(ctx)

		close(release)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, <-results, context.Canceled)
		require.ErrorIs(t, <-results, context.Canceled)
		require.EqualValues(t, 1, stops.Load())
	})
}
