package dispatcher

import (
	"context"
	"errors"
	"io"
	"sync/atomic"

	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

// MaxResponseBytes is the per-response safety ceiling for built-in HTTP dispatchers.
const MaxResponseBytes = 16 << 20

type readBudgetKey struct{}
type readBudget struct {
	remaining atomic.Int64
	parent    *readBudget
}

// WithReadBudget adds a cumulative response-body allowance shared by every
// backend attempt under ctx. A child allowance never replaces its ancestors.
func WithReadBudget(ctx context.Context, limit int64) context.Context {
	if limit <= 0 {
		return ctx
	}

	budget := new(readBudget)
	budget.parent, _ = ctx.Value(readBudgetKey{}).(*readBudget)
	budget.remaining.Store(limit)

	return context.WithValue(ctx, readBudgetKey{}, budget)
}

type countedBody struct {
	reader io.Reader
	budget *readBudget
}

var errReadLimit = errors.New("combined shard responses exceed max_read_bytes")

// Charge actual reads rather than reserving buffer capacity. Never hold a lock
// across network I/O. Bound each in-flight read and allow an EOF probe when a
// response exactly fills the remaining budget.
func (body countedBody) Read(buffer []byte) (int, error) {
	const chunk = 32 << 10

	buffer = buffer[:min(len(buffer), chunk)]

	for budget := body.budget; budget != nil; budget = budget.parent {
		left := budget.remaining.Load()
		if left < 0 {
			return 0, errReadLimit
		}

		if left < int64(len(buffer)) {
			buffer = buffer[:left+1]
		}
	}

	count, err := body.reader.Read(buffer)
	exceeded := false

	for budget := body.budget; budget != nil; budget = budget.parent {
		if budget.remaining.Add(-int64(count)) < 0 {
			exceeded = true
		}
	}

	if exceeded {
		return 0, errReadLimit
	}

	return count, err //nolint:wrapcheck // io.Reader must return io.EOF verbatim.
}

// ReadResponseBody enforces the backend limit and any shared request limits
// before decoding. An explicit per-backend limit retains its public error code.
func ReadResponseBody(ctx context.Context, reader io.Reader, configured int64) ([]byte, error) {
	limit := configured
	if limit <= 0 || limit > MaxResponseBytes {
		limit = MaxResponseBytes
	}

	if budget, ok := ctx.Value(readBudgetKey{}).(*readBudget); ok {
		reader = countedBody{reader: reader, budget: budget}
	}

	body, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if errors.Is(err, errReadLimit) {
		return nil, qerror.New(qerror.CodeResourceExhausted, "%s", errReadLimit)
	}

	if err != nil {
		return nil, qerror.UpstreamTransportError(err)
	}

	if int64(len(body)) <= limit {
		return body, nil
	}

	if configured > 0 {
		return nil, qerror.New(qerror.CodeResourceExhausted, "result exceeds max_response_bytes (%d)", limit)
	}

	return nil, qerror.New(qerror.CodeUnavailable, "upstream response exceeds %d bytes", MaxResponseBytes)
}
