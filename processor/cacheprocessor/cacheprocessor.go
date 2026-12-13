// Package cacheprocessor caches results at a configured pipeline position.
package cacheprocessor

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"text/template"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/minuk-dev/opentelemetry-querier/processor"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

var errStopped = qerror.New(qerror.CodeUnavailable, "cache processor stopped")

var errCacheBounds = errors.New("cache requires positive ttl and max_bytes and nonnegative max_entry_bytes")

// Config bounds the cache and optionally selects additional key dimensions.
type Config struct {
	RequireVerifiedIdentity bool          `mapstructure:"require_verified_identity"`
	TTL                     time.Duration `mapstructure:"ttl"`
	MaxEntryBytes           int           `mapstructure:"max_entry_bytes"`
	MaxBytes                int           `mapstructure:"max_bytes"`
	Key                     string        `mapstructure:"key"`
}

// New builds a local cache processor.
func New(cfg Config) (*Processor, error) {
	if cfg.TTL <= 0 || cfg.MaxBytes <= 0 || cfg.MaxEntryBytes < 0 {
		return nil, errCacheBounds
	}

	var keyTemplate *template.Template

	if cfg.Key != "" {
		parsed, err := template.New("cache key").Option("missingkey=error").Parse(cfg.Key)
		if err != nil {
			return nil, fmt.Errorf("parse cache key: %w", err)
		}

		keyTemplate = parsed
	}

	return &Processor{
		Base: processor.Base{}, cfg: cfg, keyTemplate: keyTemplate, mu: sync.Mutex{},
		entries: make(map[cacheKey]*list.Element), lru: list.List{},
		active: 0, stopping: make(chan struct{}), drained: make(chan struct{}),
		bytes: 0, flights: make(map[cacheKey]*cacheFlight),
	}, nil
}

type cacheKey [sha256.Size]byte

type cacheEntry struct {
	key      cacheKey
	payload  []byte
	vector   *metricSnapshot
	retained int
	expires  time.Time
}

func (e *cacheEntry) size() int { return sha256.Size + e.retained }

type cacheFlight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	result  *qdata.Result
	err     error
	entry   *cacheEntry
}

// Processor owns an isolated cache for its position in one pipeline.
type Processor struct {
	processor.Base

	cfg         Config
	keyTemplate *template.Template

	mu       sync.Mutex
	entries  map[cacheKey]*list.Element
	lru      list.List
	bytes    int
	flights  map[cacheKey]*cacheFlight
	active   int // Includes canceled dispatches whose last waiter has left.
	stopping chan struct{}
	drained  chan struct{}
}

func cacheEligible(query *qdata.Query) bool {
	if query.GetPlan() == nil || qdata.TenantID(query) == "" ||
		qdata.Metadata(query, qdata.MetadataImplicitEvaluationTime) != "" {
		return false
	}

	mode := query.GetContext()

	return (mode == qdata.ContextInstant || mode == qdata.ContextRange) && query.GetRange().GetEnd() != nil
}

// RequiresTerminalDispatchPosition keeps response filtering outside the verified cache.
func (c *Processor) RequiresTerminalDispatchPosition() bool { return c.cfg.RequireVerifiedIdentity }

// ProcessDispatch serves a cached response or shares a downstream execution.
func (c *Processor) ProcessDispatch(
	ctx context.Context, query *qdata.Query, next processor.DispatchFunc, respond processor.RespondFunc,
) (*qdata.Result, error) {
	if c.stopped() {
		return nil, errStopped
	}

	if !cacheEligible(query) {
		return runDirect(ctx, query, next, respond)
	}

	identity, verified := qdata.IdentityFromContext(ctx)
	if c.cfg.RequireVerifiedIdentity && !matchesVerifiedTenant(query, identity, verified) {
		return runDirect(ctx, query, next, respond)
	}

	// The default key only reads the request. Templates may invoke methods
	// and isolate selected headers, so give them a private snapshot.
	snapshot := query
	if c.keyTemplate != nil {
		snapshot = proto.CloneOf(query)
	}

	key, err := c.keyWithIdentity(snapshot, identity, verified)
	if err != nil {
		return runDirect(ctx, query, next, respond)
	}

	err = ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("wait for cache result: %w", qerror.UpstreamTransportError(err))
	}

	entry, flight := c.acquire(ctx, key, next, snapshot)
	if entry != nil {
		processor.ObserveCache(ctx, true)

		return serveEntry(ctx, query, entry, next, respond)
	}

	if flight == nil {
		return nil, errStopped
	}

	processor.ObserveCache(ctx, false)

	defer c.release(key, flight)

	return c.finishFlight(ctx, key, flight, respond)
}

// Shutdown stops admission and waits for detached dispatches. A caller can
// retry with a fresh context if a downstream handler is slow to return.
func (c *Processor) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	if !c.stopped() {
		close(c.stopping)
		// Removed flights are already canceled. Detach the remaining slots so
		// response processors finishing later cannot publish into the cache.
		for _, flight := range c.flights {
			flight.cancel()
		}

		clear(c.flights)
		clear(c.entries)
		c.lru.Init()

		c.bytes = 0
		if c.active == 0 {
			close(c.drained)
		}
	}

	idle := c.active == 0
	c.mu.Unlock()

	if idle {
		return nil
	}

	select {
	case <-c.drained:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("drain cache dispatches: %w", ctx.Err())
	}
}

func matchesVerifiedTenant(query *qdata.Query, identity qdata.Identity, verified bool) bool {
	return verified && identity.Authority != "" && identity.Principal != "" && identity.Tenant == qdata.TenantID(query)
}

func (c *Processor) keyWithIdentity(query *qdata.Query, identity qdata.Identity, verified bool) (cacheKey, error) {
	key, err := c.key(query)
	if err != nil || !verified {
		return key, err
	}

	return verifiedKey(key, identity)
}

func verifiedKey(key cacheKey, identity qdata.Identity) (cacheKey, error) {
	normalize := func(values []string) []string {
		out := append([]string(nil), values...)
		slices.Sort(out)

		return slices.Compact(out)
	}
	identity.Groups = normalize(identity.Groups)
	identity.Roles = normalize(identity.Roles)
	identity.Scopes = normalize(identity.Scopes)

	encoded, err := json.Marshal(identity)
	if err != nil {
		return cacheKey{}, fmt.Errorf("encode verified identity: %w", err)
	}

	hash := sha256.New()
	_, _ = hash.Write(key[:])
	_, _ = hash.Write(encoded)

	return cacheKey(hash.Sum(nil)), nil
}

func runDirect(
	ctx context.Context, query *qdata.Query, next processor.DispatchFunc, respond processor.RespondFunc,
) (*qdata.Result, error) {
	result, err := next(ctx, query)
	if err != nil {
		return nil, err
	}

	return respond(result)
}

func serveEntry(
	ctx context.Context, query *qdata.Query, entry *cacheEntry, next processor.DispatchFunc,
	respond processor.RespondFunc,
) (*qdata.Result, error) {
	if entry.vector != nil {
		return respond(entry.vector.restore())
	}

	result := new(qdata.Result)

	err := proto.Unmarshal(entry.payload, result)
	if err != nil {
		return runDirect(ctx, query, next, respond)
	}

	return respond(result)
}

func (c *Processor) key(query *qdata.Query) (cacheKey, error) {
	var (
		options proto.MarshalOptions
		variant []byte
	)

	options.Deterministic = true

	if c.keyTemplate != nil {
		hasher := sha256.New()

		err := c.keyTemplate.Execute(hasher, query)
		if err != nil {
			return cacheKey{}, fmt.Errorf("render cache key: %w", err)
		}

		variant = hasher.Sum(nil)
	}

	headers := query.GetHeader()
	if c.keyTemplate != nil {
		// A template chooses other header dimensions. Credentials always
		// partition results alongside the rewritten query and metadata.
		credentials := maps.Clone(headers)
		maps.DeleteFunc(credentials, func(name string, _ *qdata.HeaderValues) bool {
			return !strings.EqualFold(name, "Authorization") && !strings.EqualFold(name, "Cookie")
		})
		query.Header = credentials
	}

	encoded, err := options.Marshal(query)
	if c.keyTemplate != nil {
		query.Header = headers
	}

	if err != nil {
		return cacheKey{}, fmt.Errorf("encode cache key: %w", err)
	}

	if variant == nil {
		return sha256.Sum256(encoded), nil
	}

	hasher := sha256.New()
	_, _ = hasher.Write(variant)
	_, _ = hasher.Write(encoded)

	return cacheKey(hasher.Sum(nil)), nil
}

func (c *Processor) finishFlight(
	ctx context.Context, key cacheKey, flight *cacheFlight, respond processor.RespondFunc,
) (*qdata.Result, error) {
	select {
	case <-flight.done:
	case <-c.stopping:
		return nil, errStopped
	case <-ctx.Done():
	}

	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("wait for cache result: %w", qerror.UpstreamTransportError(err))
	}

	if c.stopped() {
		return nil, errStopped
	}

	if flight.err != nil {
		return nil, flight.err
	}

	result, err := respond(flight.copyResult())
	if err != nil {
		return nil, err
	}

	err = ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("wait for cache result: %w", qerror.UpstreamTransportError(err))
	}

	c.publish(ctx, key, flight)

	return result, nil
}

// copyResult runs after done closes. Every waiter owns its response,
// including the first caller and any per-request filtering it performs.
func (f *cacheFlight) copyResult() *qdata.Result {
	if f.entry != nil && f.entry.vector != nil {
		return f.entry.vector.restore()
	}

	return proto.CloneOf(f.result)
}

// reusable checks completed results only after the dispatch goroutine has
// published its fields by closing done. Active work can always be shared.
func (f *cacheFlight) reusable() bool {
	select {
	case <-f.done:
		return f.entry != nil && time.Now().Before(f.entry.expires)
	default:
		return true
	}
}

// acquire checks both maps under the same lock so concurrent misses share the
// dispatch even if the first response is still running its result processors.
func (c *Processor) acquire(
	ctx context.Context, key cacheKey, next processor.DispatchFunc, query *qdata.Query,
) (*cacheEntry, *cacheFlight) {
	c.mu.Lock()

	if c.stopped() {
		c.mu.Unlock()

		return nil, nil
	}

	if element := c.entries[key]; element != nil {
		entry, _ := element.Value.(*cacheEntry)
		if time.Now().Before(entry.expires) {
			c.lru.MoveToFront(element)
			c.mu.Unlock()

			return entry, nil
		}

		c.remove(element)
	}

	if flight := c.flights[key]; flight != nil && flight.reusable() {
		flight.waiters++
		c.mu.Unlock()

		return nil, flight
	}

	// Each caller keeps its own deadline. The shared work lasts until dispatch
	// completes or its last waiter leaves.
	dispatchCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	flight := &cacheFlight{done: make(chan struct{}), cancel: cancel, waiters: 1, result: nil, err: nil, entry: nil}
	c.active++
	c.flights[key] = flight
	c.mu.Unlock()

	// Clone only for the goroutine that owns a miss, before its caller can
	// return on cancellation. Never hold the LRU lock during a deep copy.
	if c.keyTemplate == nil {
		query = proto.CloneOf(query)
	}

	go func() {
		defer c.dispatchDone()
		defer cancel()

		c.dispatch(dispatchCtx, key, flight, next, query)
	}()

	return nil, flight
}

func (c *Processor) dispatch(
	ctx context.Context, key cacheKey, flight *cacheFlight, next processor.DispatchFunc, query *qdata.Query,
) {
	flight.result, flight.err = next(ctx, query)
	if flight.err != nil {
		c.mu.Lock()

		if c.flights[key] == flight {
			delete(c.flights, key)
		}

		c.mu.Unlock()
	} else if ctx.Err() == nil {
		flight.entry = c.encode(key, flight.result)
		if flight.entry != nil && flight.entry.vector != nil {
			flight.result = nil
		}
	}

	close(flight.done)
}

func (c *Processor) encode(key cacheKey, result *qdata.Result) *cacheEntry {
	metadata := result.GetLogs().GetSearchMetadata()
	if result == nil || metadata.GetTimedOut() || metadata.GetShards().GetFailed() > 0 {
		return nil
	}

	limit := c.cfg.MaxBytes - sha256.Size
	if c.cfg.MaxEntryBytes > 0 {
		limit = min(limit, c.cfg.MaxEntryBytes)
	}

	wireSize := proto.Size(result)
	if wireSize > limit {
		return nil
	}

	// A lossless vector owns its strings and needs no temporary wire buffer.
	if snapshot, size := snapshotMetrics(result, limit); snapshot != nil {
		return &cacheEntry{key: key, payload: nil, vector: snapshot,
			expires: time.Now().Add(c.cfg.TTL), retained: max(size, wireSize)}
	}

	payload, err := proto.Marshal(result)
	if err != nil || len(payload) > limit {
		return nil
	}

	return &cacheEntry{key: key, payload: payload, expires: time.Now().Add(c.cfg.TTL),
		retained: len(payload), vector: nil}
}

func (c *Processor) release(key cacheKey, flight *cacheFlight) {
	c.mu.Lock()
	defer c.mu.Unlock()

	flight.waiters--

	if flight.waiters == 0 && c.flights[key] == flight {
		delete(c.flights, key)
		flight.cancel()
	}
}

// publish retains results only once a caller has successfully processed them.
// Other callers still run their own response processors against a private copy.
func (c *Processor) publish(ctx context.Context, key cacheKey, flight *cacheFlight) {
	entry := flight.entry
	if entry == nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.flights[key] != flight || ctx.Err() != nil || !time.Now().Before(entry.expires) {
		return
	}

	for entry.size() > c.cfg.MaxBytes-c.bytes {
		c.remove(c.lru.Back())
	}

	c.entries[key] = c.lru.PushFront(entry)
	c.bytes += entry.size()

	delete(c.flights, key)
}

func (c *Processor) remove(element *list.Element) {
	entry, _ := element.Value.(*cacheEntry)
	c.bytes -= entry.size()

	delete(c.entries, entry.key)
	c.lru.Remove(element)
}

func (c *Processor) stopped() bool {
	select {
	case <-c.stopping:
		return true
	default:
		return false
	}
}

func (c *Processor) dispatchDone() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.active--
	if c.active == 0 && c.stopped() {
		close(c.drained)
	}
}
