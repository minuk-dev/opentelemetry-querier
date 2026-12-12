package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/minuk-dev/opentelemetry-querier/extension/jwtauthextension"
	"google.golang.org/grpc/codes"
)

type signingFixture struct {
	config jwtauthextension.Config
	key    *rsa.PrivateKey
}

func newSigningFixture(t *testing.T) *signingFixture {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	checkAuthErr(t, err)

	public := pem.EncodeToMemory(&pem.Block{Type: "RSA PUBLIC KEY", Headers: nil,
		Bytes: x509.MarshalPKCS1PublicKey(&key.PublicKey)})
	path := filepath.Join(t.TempDir(), "verify.pem")
	checkAuthErr(t, os.WriteFile(path, public, 0600))

	var cfg jwtauthextension.Config

	cfg.Issuer, cfg.Audience, cfg.PublicKeyFile = "authority", "querier", path
	cfg.Algorithms = []string{"RS256"}
	cfg.GroupClaim, cfg.TenantClaim = "groups", "tenant"

	return &signingFixture{config: cfg, key: key}
}

func (s *signingFixture) headers(t *testing.T, configure func(*jwt.Token, jwt.MapClaims)) http.Header {
	t.Helper()

	claims := jwt.MapClaims{"sub": authUser, "tenant": authTenant, "iss": s.config.Issuer, "aud": s.config.Audience,
		"exp": time.Now().Add(time.Minute).Unix()}

	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	if configure != nil {
		configure(token, claims)
	}

	value, err := token.SignedString(s.key)
	checkAuthErr(t, err)

	return http.Header{"Authorization": {"Bearer " + value}}
}

func TestSignedJWTAdmission(t *testing.T) {
	t.Parallel()
	signer := newSigningFixture(t)
	transport := startAuthTransport(t, jwtauthextension.NewFactory(), &signer.config)
	transport.check(t, signer.headers(t, nil), http.StatusOK, codes.OK)
	other := newSigningFixture(t)
	wrongAudience := signer.headers(t, func(_ *jwt.Token, claims jwt.MapClaims) { claims["aud"] = "other" })

	otherAlgorithm := signer.headers(t, func(token *jwt.Token, _ jwt.MapClaims) {
		token.Method = jwt.SigningMethodRS512
		token.Header["alg"] = token.Method.Alg()
	})
	for name, headers := range map[string]http.Header{
		"missing":              {},
		"untrusted signature":  other.headers(t, nil),
		"wrong audience":       wrongAudience,
		"disallowed algorithm": otherAlgorithm,
		"wrong issuer":         signer.headers(t, func(_ *jwt.Token, claims jwt.MapClaims) { claims["iss"] = "other" }),
		"expired": signer.headers(t, func(_ *jwt.Token, claims jwt.MapClaims) {
			claims["exp"] = time.Now().Add(-time.Hour).Unix()
		}),
		"not active": signer.headers(t, func(_ *jwt.Token, claims jwt.MapClaims) {
			claims["nbf"] = time.Now().Add(time.Hour).Unix()
		}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			isolated := startAuthTransport(t, jwtauthextension.NewFactory(), &signer.config)
			isolated.check(t, headers, http.StatusUnauthorized, codes.Unauthenticated)
		})
	}
}
