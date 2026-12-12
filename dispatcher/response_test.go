package dispatcher_test

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

func TestReadBudget(t *testing.T) {
	t.Parallel()
	parent := dispatcher.WithReadBudget(t.Context(), 6)

	child := dispatcher.WithReadBudget(parent, 3)
	for _, value := range []string{"ab", "c"} {
		data, err := dispatcher.ReadResponseBody(child, strings.NewReader(value), 0)
		if err != nil || string(data) != value {
			t.Fatalf("exact limit: %s %v", data, err)
		}
	}

	source := strings.NewReader("too many bytes")

	data, err := dispatcher.ReadResponseBody(child, source, 0)
	if data != nil || qerror.CodeOf(err) != qerror.CodeResourceExhausted || source.Len() != len("too many bytes")-1 {
		t.Fatalf("expected failure on first excess byte: %v, %d unread", err, source.Len())
	}

	_, err = dispatcher.ReadResponseBody(dispatcher.WithReadBudget(parent, 0), strings.NewReader("abc"), 0)
	if qerror.CodeOf(err) != qerror.CodeResourceExhausted {
		t.Fatalf("missing parent charge: %v", err)
	}

	_, err = dispatcher.ReadResponseBody(t.Context(), strings.NewReader("abc"), 2)
	if qerror.CodeOf(err) != qerror.CodeResourceExhausted {
		t.Fatalf("missing backend limit: %v", err)
	}
}

func TestConcurrentResponses(t *testing.T) {
	t.Parallel()
	ctx := dispatcher.WithReadBudget(t.Context(), 8)

	var (
		workers  sync.WaitGroup
		accepted atomic.Int64
	)

	for range 8 {
		workers.Go(func() {
			data, err := dispatcher.ReadResponseBody(ctx, strings.NewReader("a"), 0)
			if err == nil {
				accepted.Add(int64(len(data)))

				return
			}

			if qerror.CodeOf(err) != qerror.CodeResourceExhausted {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}

	workers.Wait()

	if accepted.Load() != 8 {
		t.Fatalf("accepted %d bytes", accepted.Load())
	}

	_, err := dispatcher.ReadResponseBody(ctx, strings.NewReader("extra"), 0)
	if qerror.CodeOf(err) != qerror.CodeResourceExhausted {
		t.Fatalf("expected a shared cap, got %v", err)
	}
}
