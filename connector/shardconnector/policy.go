package shardconnector

import (
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

type builtinPolicy Config

func (p builtinPolicy) Resolve(_ *qdata.Query, names []string) ([]string, error) {
	switch p.Fallback {
	case "fan_out":
		return names, nil
	case "default_shard":
		return []string{p.DefaultShard}, nil
	default:
		return nil, qerror.New(qerror.CodeInvalidArgument, "shard: no deterministic route")
	}
}
