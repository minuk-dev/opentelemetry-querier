// Package basicauthextension authenticates credentials against mounted bcrypt hashes.
package basicauthextension

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"

	"golang.org/x/crypto/bcrypt"

	"github.com/minuk-dev/opentelemetry-querier/component/extension/auth"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

const (
	maxBasicHeaderBytes    = 8192
	maxBcryptPasswordBytes = 72
	minBcryptCost          = 10
	maxBcryptCost          = 16
)

type basicAccountRecord struct {
	hash    []byte
	tenants []string
}

type basicCredentials struct {
	authority string
	challenge string
	accounts  map[string]basicAccountRecord
	fallback  basicAccountRecord
}

func basicAuthenticator(cfg Config) (auth.AuthenticatorFunc, error) {
	err := cfg.validate()
	if err != nil {
		return nil, err
	}

	store := basicCredentials{
		authority: cfg.Authority,
		challenge: "Basic realm=" + strconv.Quote(cfg.Realm),
		accounts:  make(map[string]basicAccountRecord, len(cfg.Accounts)),
		fallback:  basicAccountRecord{hash: nil, tenants: nil},
	}
	for name, values := range cfg.Accounts {
		record, err := loadBasicAccount(name, values)
		if err != nil {
			return nil, err
		}

		store.accounts[name] = record
		store.fallback = record
	}

	return store.authenticate, nil
}

func loadBasicAccount(name string, values BasicAccount) (basicAccountRecord, error) {
	var empty basicAccountRecord
	if name == "" || strings.Contains(name, ":") || len(values.Tenants) == 0 {
		return empty, errBasicAccount
	}

	data, err := os.ReadFile(values.HashFile)
	if err != nil {
		return empty, fmt.Errorf("basic hash file: %w", err)
	}

	hash := []byte(strings.TrimSpace(string(data)))

	cost, err := bcrypt.Cost(hash)
	if err != nil || cost < minBcryptCost || cost > maxBcryptCost {
		return empty, errBasicHash
	}

	return basicAccountRecord{hash: hash, tenants: values.Tenants}, nil
}

func (store basicCredentials) authenticate(_ context.Context, headers http.Header) (auth.Principal, error) {
	denied := func() (auth.Principal, error) {
		err := qerror.New(qerror.CodeUnauthenticated, "invalid basic credentials")
		err.Challenge = store.challenge

		return auth.Principal{}, err
	}

	values := headers.Values("Authorization")
	if len(values) != 1 || len(values[0]) > maxBasicHeaderBytes {
		return denied()
	}

	var request http.Request

	request.Header = http.Header{"Authorization": values}

	username, password, ok := request.BasicAuth()
	if !ok || len(password) > maxBcryptPasswordBytes {
		return denied()
	}

	record, found := store.accounts[username]
	if !found {
		record = store.fallback
	}

	if bcrypt.CompareHashAndPassword(record.hash, []byte(password)) != nil || !found {
		return denied()
	}

	return auth.Principal{
		Identity: qdata.Identity{
			Authority: store.authority, Principal: username, Tenant: "",
			Groups: nil, Roles: nil, Scopes: nil,
		},
		Tenants: record.tenants,
	}, nil
}
