package authratelimitprocessor

import "math"

// Config configures rate limiting.
type Config struct {
	// RequestsPerSecond is the sustained per-key query rate; zero disables rate
	// limiting.
	RequestsPerSecond float64 `mapstructure:"requests_per_second"`
	// Burst is the bucket capacity; defaults to ceil(RequestsPerSecond) or 1.
	Burst int `mapstructure:"burst"`
	// PerTenant keys the limiter by tenant id instead of applying one global
	// bucket.
	PerTenant bool `mapstructure:"per_tenant"`
	// MaxKeys caps how many distinct rate-limit keys hold their own bucket. Once
	// the cap is reached, serving an unseen key costs a token from a shared
	// admission bucket and evicts the least recently used key, so a caller
	// cycling tenant ids can neither grow the map without bound nor buy itself
	// more than the configured rate. Defaults to defaultMaxKeys.
	MaxKeys int `mapstructure:"max_keys"`
}

// defaultMaxKeys bounds the bucket map when max_keys is unset. The keys are
// request-derived (tenant ids), so without a cap the map is an unbounded
// allocation driven by whoever is calling.
const defaultMaxKeys = 10_000

func (cfg Config) limits() (int, int) {
	burst := cfg.Burst
	if burst <= 0 {
		burst = max(int(math.Ceil(cfg.RequestsPerSecond)), 1)
	}

	maxKeys := cfg.MaxKeys
	if maxKeys <= 0 {
		maxKeys = defaultMaxKeys
	}

	return burst, maxKeys
}
