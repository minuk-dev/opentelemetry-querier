package querier

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var errServiceUsed = errors.New("querier: service already started or stopped; build a new service")

// The channels are allocated on the first call to each operation and never
// replaced. No component callback runs under the lifecycle mutex.
type serviceLifecycle struct {
	mu        sync.Mutex
	startDone chan struct{}
	stopDone  chan struct{}
	stopErr   error // Published by closing stopDone.
}

// Start starts extensions, pipelines, then acceptors. A service is single-use.
func (svc *Service) Start(ctx context.Context) error {
	state := &svc.lifecycle
	state.mu.Lock()
	if state.startDone != nil || state.stopDone != nil {
		state.mu.Unlock()

		return errServiceUsed
	}

	state.startDone = make(chan struct{})

	state.mu.Unlock()
	defer close(state.startDone)

	return svc.start(ctx)
}

// Shutdown waits for startup or rollback before stopping components once.
// Other callers can stop waiting independently using their own contexts.
func (svc *Service) Shutdown(ctx context.Context) error {
	state := &svc.lifecycle
	state.mu.Lock()
	if started := state.startDone; started != nil {
		state.mu.Unlock()

		err := waitForLifecycle(ctx, started)
		if err != nil {
			return err
		}

		state.mu.Lock()
	}

	if stopped := state.stopDone; stopped != nil {
		state.mu.Unlock()

		err := waitForLifecycle(ctx, stopped)
		if err != nil {
			return err
		}

		return state.stopErr
	}

	state.stopDone = make(chan struct{})
	state.mu.Unlock()
	state.stopErr = svc.shutdown(ctx)
	close(state.stopDone)

	return state.stopErr
}

func waitForLifecycle(ctx context.Context, done <-chan struct{}) error {
	// A completed operation takes precedence over a caller's expired deadline.
	select {
	case <-done:
		return nil
	default:
	}

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for querier lifecycle: %w", ctx.Err())
	}
}
