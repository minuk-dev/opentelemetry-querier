package basicauthextension

import (
	"errors"
	"strings"
)

// Config authenticates clients against mounted bcrypt hashes.
type Config struct {
	Authority string                  `mapstructure:"authority"`
	Realm     string                  `mapstructure:"realm"`
	Accounts  map[string]BasicAccount `mapstructure:"accounts"`
}

// BasicAccount maps one username to a password hash and verified tenant scope.
type BasicAccount struct {
	HashFile string   `mapstructure:"hash_file"`
	Tenants  []string `mapstructure:"tenants"`
}

var (
	errBasicConfig  = errors.New("basic identity requires authority, realm and accounts")
	errBasicRealm   = errors.New("basic realm must contain printable ASCII")
	errBasicAccount = errors.New("each basic account needs a valid username and tenant scope")
	errBasicHash    = errors.New("basic hash must be bcrypt with cost between 10 and 16")
)

func (cfg Config) validate() error {
	if cfg.Authority == "" || cfg.Realm == "" || len(cfg.Accounts) == 0 {
		return errBasicConfig
	}

	if strings.ContainsFunc(cfg.Realm, func(character rune) bool { return character < ' ' || character > '~' }) {
		return errBasicRealm
	}

	return nil
}
