package querier

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"os"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

//go:embed shared_quota.lua
var admitSharedQuota string

type sharedQuota struct {
	cfg    SharedQuotaConfig
	client *redis.Client
}

var (
	errSharedQuotaURLFile = errors.New("cannot read shared quota Redis URL file")
	errSharedQuotaURL     = errors.New("invalid shared quota Redis URL")
)

func newSharedQuota(cfg SharedQuotaConfig) (*sharedQuota, error) {
	err := cfg.prepare()
	if err != nil {
		return nil, err
	}

	url, err := os.ReadFile(cfg.RedisURLFile)
	if err != nil {
		return nil, errSharedQuotaURLFile
	}

	options, err := redis.ParseURL(strings.TrimSpace(string(url)))
	if err != nil {
		return nil, errSharedQuotaURL
	}

	options.MaxRetries = -1
	options.ContextTimeoutEnabled = true
	options.DialTimeout = cfg.Timeout
	options.ReadTimeout = cfg.Timeout
	options.WriteTimeout = cfg.Timeout

	return &sharedQuota{cfg: cfg, client: redis.NewClient(options)}, nil
}

func (q *sharedQuota) admit(ctx context.Context) error {
	identity, ok := qdata.IdentityFromContext(ctx)
	if !ok || identity.Tenant == "" {
		return qerror.New(qerror.CodeUnauthenticated, "shared quota requires verified tenant")
	}

	ctx, cancel := context.WithTimeout(ctx, q.cfg.Timeout)
	defer cancel()

	tenant := sha256.Sum256([]byte(identity.Tenant))
	prefix := "querier-quota:{" + q.cfg.Namespace + "}:"

	keys := []string{prefix + "tenant:" + hex.EncodeToString(tenant[:]), prefix + "deployment"}

	answer, err := q.client.Eval(ctx, admitSharedQuota, keys,
		q.cfg.Tenant.Rate, q.cfg.Tenant.Burst, q.cfg.Deployment.Rate, q.cfg.Deployment.Burst).Int()
	if err != nil {
		return qerror.New(qerror.CodeUnavailable, "shared quota store unavailable")
	}

	if answer != 1 {
		return qerror.New(qerror.CodeResourceExhausted, "shared query quota exceeded")
	}

	return nil
}

func (svc *Service) closeQuotaOnBuildFailure(builtOK *bool) {
	if !*builtOK && svc.quota != nil {
		_ = svc.quota.client.Close()
	}
}
