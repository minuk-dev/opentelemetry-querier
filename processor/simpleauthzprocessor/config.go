package simpleauthzprocessor

import (
	"errors"
	"fmt"
)

// EnforceLabel is a matcher injected into an allowed query to scope what the
// subject can see. It mirrors queryrewrite's EnforceLabel so a rule can pin a
// static value or the resolved tenant id.
type EnforceLabel struct {
	// Name is the label to constrain.
	Name string `mapstructure:"name"`
	// Value is a static matcher value; ignored when FromTenant is true.
	Value string `mapstructure:"value"`
	// FromTenant uses the resolved tenant id as the matcher value.
	FromTenant bool `mapstructure:"from_tenant"`
}

// Rule is one entry in the ordered policy. The first rule whose Subjects match
// the resolved subject decides the outcome; a rule with no Subjects is a
// catch-all.
type Rule struct {
	// Subjects lists the subject ids this rule applies to. Empty matches any
	// subject (catch-all), letting a trailing rule express a per-policy default.
	Subjects []string `mapstructure:"subjects"`
	// Effect is "allow" or "deny"; empty defaults to "deny".
	Effect string `mapstructure:"effect"`
	// EnforceLabels are injected when the rule allows the query.
	EnforceLabels []EnforceLabel `mapstructure:"enforce_labels"`
}

// GroupRule grants or denies requests by a verified group name.
type GroupRule struct {
	Groups        []string       `mapstructure:"groups"`
	Effect        string         `mapstructure:"effect"`
	EnforceLabels []EnforceLabel `mapstructure:"enforce_labels"`
}

// Config configures subject resolution and the authorization policy.
type Config struct {
	GroupRules []GroupRule `mapstructure:"group_rules"`
	// SubjectHeader is the request header carrying the subject id.
	SubjectHeader string `mapstructure:"subject_header"`
	// FromTenant resolves the subject from the tenant id instead of the header.
	FromTenant bool `mapstructure:"from_tenant"`
	// DefaultSubject is used when neither the header nor the tenant resolves one.
	DefaultSubject string `mapstructure:"default_subject"`
	// Required rejects queries for which no subject resolves.
	Required bool `mapstructure:"required"`
	// DefaultEffect ("allow" or "deny") applies when no rule matches; empty
	// defaults to "deny" so the processor fails closed.
	DefaultEffect string `mapstructure:"default_effect"`
	// Rules is the ordered policy; the first matching rule wins.
	Rules []Rule `mapstructure:"rules"`
}

// DefaultSubjectHeader is the conventional request header carrying the subject
// (user) id when subject_header is not configured.
const DefaultSubjectHeader = "X-Scope-User"

// Policy effects. Any value other than these is rejected at construction.
const (
	EffectAllow = "allow"
	EffectDeny  = "deny"
)

var (
	errGroupsRequired = errors.New("groups are required")
	// errUnknownEffect is returned for an effect that is neither allow nor deny.
	errUnknownEffect = errors.New("simpleauthz: unknown effect")
	// errLabelNameEmpty is returned for an enforce_label with no name.
	errLabelNameEmpty = errors.New("simpleauthz: enforce_label name is required")
)

// Validate rejects a policy that would behave surprisingly: an unknown effect
// (which must never silently allow), or an enforce_label with no name. It is
// called by the factory so misconfiguration fails at startup, not per query.
func Validate(cfg Config) error {
	err := validateEffect("default_effect", cfg.DefaultEffect)
	if err != nil {
		return err
	}

	for index, rule := range cfg.Rules {
		err = validateEffect(fmt.Sprintf("rules[%d].effect", index), rule.Effect)
		if err != nil {
			return err
		}

		for labelIndex, label := range rule.EnforceLabels {
			if label.Name == "" {
				return fmt.Errorf("%w: rules[%d].enforce_labels[%d]", errLabelNameEmpty, index, labelIndex)
			}
		}
	}

	return validateGroups(cfg.GroupRules)
}

func validateGroups(rules []GroupRule) error {
	for index, rule := range rules {
		if len(rule.Groups) == 0 {
			return fmt.Errorf("group_rules[%d]: %w", index, errGroupsRequired)
		}

		err := validateEffect(fmt.Sprintf("group_rules[%d].effect", index), rule.Effect)
		if err != nil {
			return err
		}

		for labelIndex, label := range rule.EnforceLabels {
			if label.Name == "" {
				return fmt.Errorf("%w: group_rules[%d].enforce_labels[%d]", errLabelNameEmpty, index, labelIndex)
			}
		}
	}

	return nil
}

// validateEffect accepts "allow", "deny", or empty (which defaults per field);
// anything else is a typo that could misroute an authorization decision.
func validateEffect(field, effect string) error {
	switch effect {
	case "", EffectAllow, EffectDeny:
		return nil
	default:
		return fmt.Errorf("%w: %s: %q (want %q or %q)",
			errUnknownEffect, field, effect, EffectAllow, EffectDeny)
	}
}

func (cfg *Config) applyDefaults() {
	if cfg.SubjectHeader == "" {
		cfg.SubjectHeader = DefaultSubjectHeader
	}

	if cfg.DefaultEffect == "" {
		cfg.DefaultEffect = EffectDeny
	}
}
