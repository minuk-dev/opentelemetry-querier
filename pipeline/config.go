package pipeline

import (
	"errors"
	"time"
)

var errNegativeCostBudget = errors.New("query budgets must be non-negative")

// CostBudget limits estimated work before dispatch. Zero disables a limit.
type CostBudget struct {
	MaxRange     time.Duration `mapstructure:"max_range"`
	MaxPoints    int64         `mapstructure:"max_points"`
	MaxPlanNodes int64         `mapstructure:"max_plan_nodes"`
}

// Validate rejects negative query budgets.
func (b CostBudget) Validate() error {
	if b.MaxRange < 0 || b.MaxPoints < 0 || b.MaxPlanNodes < 0 {
		return errNegativeCostBudget
	}

	return nil
}

var errCircuitConfig = errors.New("invalid backend circuit breaker settings")

// CircuitConfig controls a dispatcher ID's circuit breaker.
type CircuitConfig struct {
	FailureThreshold int           `mapstructure:"failure_threshold"`
	OpenFor          time.Duration `mapstructure:"open_for"`
	ProbeLimit       int           `mapstructure:"probe_limit"`
}

// Validate rejects invalid circuit breaker thresholds and durations.
func (c CircuitConfig) Validate() error {
	if c.FailureThreshold < 0 || c.OpenFor < 0 || c.ProbeLimit < 0 || (c.FailureThreshold > 0 && c.OpenFor == 0) {
		return errCircuitConfig
	}

	return nil
}

// ConcurrencyConfig sets process-local in-flight caps and queue capacity.
type ConcurrencyConfig struct {
	PerTenant int            `mapstructure:"per_tenant"`
	Backends  map[string]int `mapstructure:"backends"`
	QueueSize int            `mapstructure:"queue_size"`
}

var (
	errConcurrencyBounds       = errors.New("concurrency caps must be non-negative")
	errConcurrencyBackendLimit = errors.New("configured backend caps must be positive")
)

func (cfg ConcurrencyConfig) validate() error {
	if cfg.PerTenant < 0 || cfg.QueueSize < 0 {
		return errConcurrencyBounds
	}

	for _, limit := range cfg.Backends {
		if limit <= 0 {
			return errConcurrencyBackendLimit
		}
	}

	return nil
}

var (
	errBackendRetryBounds  = errors.New("backend retry attempts must be 0–10 and backoff must be 0–1m")
	errBackendRetryBackoff = errors.New("backend retries require positive backoff")
)

// RetryConfig controls additional read attempts for one backend.
type RetryConfig struct {
	MaxAttempts int           `mapstructure:"max_attempts"`
	Backoff     time.Duration `mapstructure:"backoff"`
}

// Validate rejects unbounded or invalid retry settings.
func (c RetryConfig) Validate() error {
	if c.MaxAttempts < 0 || c.MaxAttempts > 10 || c.Backoff < 0 || c.Backoff > time.Minute {
		return errBackendRetryBounds
	}

	if c.MaxAttempts > 1 && c.Backoff == 0 {
		return errBackendRetryBackoff
	}

	return nil
}
