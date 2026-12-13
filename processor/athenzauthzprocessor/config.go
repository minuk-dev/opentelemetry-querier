package athenzauthzprocessor

import (
	"errors"
	"regexp"
	"time"
)

// Config selects the authenticated domain and controls query authorization.
type Config struct {
	Authenticator   string        `mapstructure:"authenticator"`
	Action          string        `mapstructure:"action"`
	ResourcePrefix  string        `mapstructure:"resource_prefix"`
	EnforceLabel    string        `mapstructure:"enforce_label"`
	RefreshInterval time.Duration `mapstructure:"refresh_interval"`
	MaxPolicyAge    time.Duration `mapstructure:"max_policy_age"`
}

const (
	defaultRefresh      = 15 * time.Minute
	defaultMaxPolicyAge = 45 * time.Minute
	maxPolicyAge        = 24 * time.Hour
)

var (
	identifier = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,127}$`)
	errConfig  = errors.New("athenzauthz: invalid authenticator, action, resource prefix or refresh window")
)

func (cfg *Config) validate() error {
	if cfg.Authenticator == "" || !identifier.MatchString(cfg.Action) ||
		!identifier.MatchString(cfg.ResourcePrefix) || cfg.RefreshInterval < time.Second ||
		cfg.MaxPolicyAge < cfg.RefreshInterval || cfg.MaxPolicyAge > maxPolicyAge {
		return errConfig
	}

	return nil
}
