// Package component mirrors go.opentelemetry.io/collector/component: it defines
// the shared vocabulary every querier component is built from — Type, ID,
// Component lifecycle, Config, Factory and per-instance Settings. Acceptors,
// processors and dispatchers all build on these so a distribution can be
// composed from independently-authored packages.
package component

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
)

var (
	// typeNameRegexp constrains component type names to lowercase alphanumerics
	// and underscores, starting with a letter (matches the collector's rule).
	typeNameRegexp = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	// errInvalidType is returned when a component type name is malformed.
	errInvalidType = errors.New("component: invalid type name")
)

// Component is the lifecycle contract shared by every querier component,
// matching component.Component in the collector.
type Component interface {
	// Start begins operation. Acceptors bind listeners here; processors and
	// dispatchers typically no-op.
	Start(ctx context.Context, host Host) error
	// Shutdown stops operation and releases resources.
	Shutdown(ctx context.Context) error
}

// Host exposes the running querier to its components. It is intentionally minimal
// for now, mirroring the collector's component.Host extension point.
type Host interface {
	// GetComponent is a placeholder for future host services (extensions,
	// telemetry). It exists so the interface can grow without breaking callers.
	GetComponent(kind, name string) any
}

// StartFunc is an adapter so a component can supply only a Start implementation.
type StartFunc func(ctx context.Context, host Host) error

// Start calls the wrapped func, treating a nil func as a no-op.
func (f StartFunc) Start(ctx context.Context, host Host) error {
	if f == nil {
		return nil
	}

	return f(ctx, host)
}

// ShutdownFunc is an adapter so a component can supply only a Shutdown impl.
type ShutdownFunc func(ctx context.Context) error

// Shutdown calls the wrapped func, treating a nil func as a no-op.
func (f ShutdownFunc) Shutdown(ctx context.Context) error {
	if f == nil {
		return nil
	}

	return f(ctx)
}

// BuildInfo describes the running distribution, surfaced to components via
// Settings (cf. component.BuildInfo).
type BuildInfo struct {
	Command string
	Version string
}

// Settings carries per-instance context handed to a factory's Create* method
// (cf. receiver.Settings / processor.Settings).
type Settings struct {
	// ID is the component instance identifier (type + name).
	ID ID
	// Logger is a component-scoped logger.
	Logger *slog.Logger
	// BuildInfo describes the distribution.
	BuildInfo BuildInfo
}

// Type is a validated component type name (e.g. "otqp", "queryrewrite").
type Type struct {
	name string
}

// NewType validates and constructs a Type.
func NewType(name string) (Type, error) {
	if !typeNameRegexp.MatchString(name) {
		return Type{}, fmt.Errorf("%w %q: must match %s", errInvalidType, name, typeNameRegexp.String())
	}

	return Type{name: name}, nil
}

// MustNewType panics on an invalid type; use it for package-level factory types.
func MustNewType(name string) Type {
	typ, err := NewType(name)
	if err != nil {
		panic(err)
	}

	return typ
}

// String returns the type name.
func (t Type) String() string { return t.name }
