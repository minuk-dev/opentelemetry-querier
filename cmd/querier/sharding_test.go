package main

import (
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/querier"
)

func TestShardedDistribution(t *testing.T) {
	t.Parallel()

	cfg, err := querier.LoadConfig("../../examples/sharded/config.yaml")
	if err != nil {
		t.Fatal(err)
	}

	factories, err := components()
	if err != nil {
		t.Fatal(err)
	}

	service, err := querier.Build(factories, cfg, buildInfo)
	if err != nil {
		t.Fatal(err)
	}

	err = service.Shutdown(t.Context())
	if err != nil {
		t.Fatal(err)
	}
}
