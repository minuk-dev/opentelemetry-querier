package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"

	"testing"

	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/connector"
	"github.com/minuk-dev/opentelemetry-querier/connector/shardconnector"
	"github.com/minuk-dev/opentelemetry-querier/dispatcher/elasticsearchdispatcher"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"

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

func TestRejectIncompatibleShardInput(t *testing.T) {
	t.Parallel()

	cfg, err := querier.LoadConfig("../../examples/sharded/config.yaml")
	if err != nil {
		t.Fatal(err)
	}

	factories, err := components()
	if err != nil {
		t.Fatal(err)
	}

	pipes := cfg.Service.Pipelines
	pipes["logs/query"] = pipes["metrics/query"]
	delete(pipes, "metrics/query")

	_, err = querier.Build(factories, cfg, buildInfo)
	if err == nil {
		t.Fatal("logs input must not feed metric shards")
	}
}

func TestCrossSignalOverShards(t *testing.T) {
	t.Parallel()

	cfg, err := querier.LoadConfig("../../examples/sharded/config.yaml")
	if err != nil {
		t.Fatal(err)
	}

	factories, err := components()
	if err != nil {
		t.Fatal(err)
	}

	cfg.Connectors["crosssignal"] = map[string]any{}
	pipes := cfg.Service.Pipelines
	parent := pipes["metrics/query"]
	parent.Dispatchers = []string{"crosssignal"}
	pipes["metrics/front"] = parent
	nested := pipes["metrics/query"]
	nested.Acceptors = []string{"crosssignal"}
	pipes["metrics/query"] = nested

	svc, err := querier.Build(factories, cfg, buildInfo)
	if err != nil {
		t.Fatal(err)
	}

	err = svc.Shutdown(t.Context())
	if err != nil {
		t.Fatal(err)
	}
}

func TestShardedElasticsearchOrder(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32

	worker := newLogShards(t, &calls)

	query := &qdata.Query{Signal: qdata.SignalLogs, Plan: qdata.Plan(qdata.SelectNode(qdata.SignalLogs, nil))}
	for direction, want := range map[string]int{"forward": 1, "backward": 4} {
		query.LogOptions = &qdata.LogOptions{Direction: direction, Limit: 1}
		result, err := worker.Dispatch(t.Context(), query)

		records := result.GetLogs().GetRecords()
		if err != nil || len(records) != 1 || records[0].GetStart().AsTime().Second() != want {
			t.Fatalf("direction %s: want second %d, got %v (%v)", direction, want, records, err)
		}
	}

	query.LogOptions.Limit = 2

	_, err := worker.Dispatch(t.Context(), query)
	if qerror.CodeOf(err) != qerror.CodeInvalidArgument || calls.Load() != 4 {
		t.Fatalf("incompatible limit should fail before either backend is called: %v, calls=%d", err, calls.Load())
	}
}

func newLogShards(t *testing.T, calls *atomic.Int32) connector.Connector {
	t.Helper()

	factory := shardconnector.NewFactory()

	cfg, ok := factory.CreateDefaultConfig().(*shardconnector.Config)
	if !ok {
		t.Fatal("invalid default configuration")
	}

	cfg.Strategy.Label = "cluster"
	cfg.Strategy.Routes = map[string]string{"seoul": "logs/a", "busan": "logs/b"}
	cfg.Fallback = "fan_out"
	targets := map[string]pipeline.Handler{}

	for index, name := range []string{"logs/a", "logs/b"} {
		targets[name] = searchShard(t, name, index, calls)
	}

	named, ok := factory.(connector.NamedFactory)
	if !ok {
		t.Fatal("shard factory requires named pipelines")
	}

	var settings component.Settings

	worker, err := named.CreateNamedConnector(t.Context(), settings, cfg, targets)
	if err != nil {
		t.Fatal(err)
	}

	return worker
}

func searchShard(t *testing.T, name string, index int, calls *atomic.Int32) *pipeline.Pipeline {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls.Add(1)

		var body struct {
			Sort []map[string]struct {
				Order string `json:"order"`
			} `json:"sort"`
		}

		err := json.NewDecoder(request.Body).Decode(&body)
		if err != nil || len(body.Sort) != 1 {
			t.Error("invalid search request")

			return
		}

		second := index + 1
		if body.Sort[0]["@timestamp"].Order == "desc" {
			second += 2
		}

		_, _ = fmt.Fprintf(writer, `{"hits":{"hits":[{"_source":{"@timestamp":"2026-01-01T00:00:0%dZ"}}]}}`, second)
	}))
	t.Cleanup(server.Close)

	var backend elasticsearchdispatcher.Config

	backend.Endpoint = server.URL
	backend.Size = index + 1

	return pipeline.New(name, nil, elasticsearchdispatcher.New(backend))
}
