This is not an opentelemetry project component.
This project is an independent community project and is not affiliated with or endorsed by the OpenTelemetry project.

# OpenTelemetry Querier

A query proxy for observability backends, modeled on the
[OpenTelemetry Collector](https://github.com/open-telemetry/opentelemetry-collector).
Where the Collector ingests telemetry through a *receiver → processor → exporter*
pipeline, the Querier proxies **queries** through an
**acceptor → processor → dispatcher** pipeline: it accepts a query, transforms it
and its results, controls tenancy, and dispatches it to storage.

```
Client ──▶ Acceptor ──▶ [ Processor chain ] ──▶ Dispatcher ──▶ Storage
                              │                                   │
   Result ◀───────────────────┘◀── (results flow back out ◀──────┘
                                     through the processors)
```

| Stage | Collector analogue | Role |
| --- | --- | --- |
| [**Acceptor**](./acceptor) | receiver | Accept client queries and feed them to the pipeline. |
| [**Processor**](./processor) | processor | Transform the query / result; short-circuit (auth, rate limit). |
| [**Dispatcher**](./dispatcher) | exporter | Execute against a storage backend and parse the response. |

Every stage operates on [**`qdata`**](./qdata) — a protobuf-defined, signal-agnostic
query & result model (the query-side analogue of the collector's `pdata`),
following the CNCF Observability TAG QLSWG draft. The default acceptor speaks
**OTQP** (OpenTelemetry Query Protocol) over gRPC and HTTP.

## Components

| Category | Component | Description |
| --- | --- | --- |
| Acceptor | [`otqp`](./acceptor/otqpacceptor) | OTQP over gRPC + HTTP (default). |
| Acceptor | [`prometheus`](./acceptor/prometheusacceptor) | Prometheus HTTP query API ingress. |
| Processor | [`cache`](./processor/cacheprocessor) | TTL-bounded result caching and coalescing at a configurable pipeline position. |
| Extension | [`bearertokenauth`](./extension/bearertokenauthextension) | Static bearer authentication. |
| Extension | [`gatewayauth`](./extension/gatewayauthextension) | Trusted gateway authentication. |
| Processor | [`authratelimit`](./processor/authratelimitprocessor) | Per-tenant rate limiting. |
| Processor | [`tenant`](./processor/tenantprocessor) | Tenant resolution + series isolation. |
| Processor | [`simpleauthz`](./processor/simpleauthzprocessor) | Per-subject authorization and query scoping. |
| Processor | [`queryrewrite`](./processor/queryrewriteprocessor) | Language-neutral plan constraint conjunction. |
| Processor | [`responsefilter`](./processor/responsefilterprocessor) | Drop/mask result attributes; feedback warnings. |
| Dispatcher | [`prometheus`](./dispatcher/prometheusdispatcher) | Upstream Prometheus HTTP query API. |

Each component is its own Go module exposing a `NewFactory()`, so new components
can be authored independently and selected via `builder.yaml`. See each
component's README for its config.

## Two-layer configuration

| File | When | Purpose |
| --- | --- | --- |
| [`builder.yaml`](./builder.yaml) | build time | Select which component *types* are compiled into a distribution (see [cmd/builder](./cmd/builder)). |
| [`config.yaml`](./config.yaml) | runtime | Declare component *instances* and wire them into named pipelines (see [querier](./querier)). |

## Quick start

Prerequisites: Go 1.26.0+, [`buf`](https://buf.build/docs/installation),
`protoc-gen-go`, `protoc-gen-go-grpc`.

```console
# 1. Generate code from protobuf, then the distribution from the manifest
$ buf generate
$ go run ./cmd/builder --config builder.yaml

# 2. Build and run
$ go build -o bin/querier ./cmd/querier
$ ./bin/querier --config config.yaml

# 3. Send a query over OTQP/HTTP (JSON)
$ curl -X POST http://localhost:4328/v1/query \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer dev-token" \
    -H "X-Scope-OrgID: acme" \
    -d '{"query":{"plan":{"root":{"select":{"signal":"SIGNAL_METRICS","filter":{"leaf":{"name":"__name__","op":"MATCH_OP_EQUAL","value":"up"}}}}}}}'
```

This example uses the structured OTQP query plan; `expr` and `dialect` are no
longer query fields. The default configuration sends the query to Prometheus at
`http://localhost:9090` and adds `tenant_id="acme"` and `namespace="team-a"`
constraints for Alice. A running backend with matching labels is needed for
non-empty results. The example bearer token authenticates the Alice service identity.

To build your own distribution outside this repository, see the
[standalone builder guide](./cmd/builder/README.md#standalone-distribution)
and [example configuration](./examples/standalone).

## Layout

This is a **multi-module workspace**: every component is its own Go module, tied
together by a root `go.work`. Because there is no single root module,
build/test/lint run per module:

```console
$ for m in $(find . -name go.mod -not -path './.git/*'); do (cd "$(dirname "$m")" && go build ./... && go test ./...); done
```

| Path | Module |
| --- | --- |
| [`proto/`](./proto) · [`gen/`](./gen) | protobuf sources and generated Go |
| [`component/`](./component) | Type, ID, Component, Factory, Settings |
| [`qdata/`](./qdata) · [`qerror/`](./qerror) | query/result model · coded errors |
| [`acceptor/`](./acceptor) · [`processor/`](./processor) · [`dispatcher/`](./dispatcher) | category interfaces + concrete components |
| [`extension/`](./extension) · [`connector/`](./connector) | service extensions and pipeline connectors |
| [`pipeline/`](./pipeline) · [`querier/`](./querier) | pipeline wiring · assembly |
| [`cmd/builder/`](./cmd/builder) · [`cmd/querier/`](./cmd/querier) | ocb-style builder · generated distribution |

### Reading a component

Each concrete component uses the same file layout. For example, to follow a
tenant setting from YAML to a query, start in [tenantprocessor](./processor/tenantprocessor).

| File | What to look for |
| --- | --- |
| [`config.go`](./processor/tenantprocessor/config.go) | Configuration fields, `mapstructure` keys, defaulting rules and validation |
| [`factory.go`](./processor/tenantprocessor/factory.go) | `NewFactory`, the registered type, default configuration and component creation |
| [`tenantprocessor.go`](./processor/tenantprocessor/tenantprocessor.go) | The runtime instance and how it processes a query |

The [builder manifest](./builder.yaml) selects the factories available to the
distribution. [Service configuration](./config.yaml) selects their instances
and pipeline order. See [the lint configuration](./.golangci.yml) for lint rules.

## Status

Early-stage implementation. Prometheus metrics and Loki/Elasticsearch logs have
native acceptors and dispatchers. Spans and profiles exist in `qdata` but have no
native dispatcher. Backend language and response support is partial; consult
each component README for its supported subset.

## Sharded backends

Use the [shard connector](connector/shardconnector/README.md) to route a query by label
or query multiple partitions of the same signal. The [two-shard example](examples/sharded/config.yaml)
connects a single Prometheus endpoint to two independent storage pipelines.

## License

[Apache License 2.0](LICENSE).
