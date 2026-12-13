# Shard connector

Use `shard` when a single signal is partitioned across storage backends. Each
target is a complete pipeline. Use disjoint partitions with stable ownership
of each full series or log record. Replicas would double-count data. Keep the
partition label in the stored data and keep the route map in sync with ingestion.

The input signal must match all targets. A cross-signal connector can feed
a shard connector through a signal-specific pipeline. Cycles are rejected
during assembly. Shared pipelines start once, downstream first, and stop in
reverse order.

## Try the two-shard example

Run two Prometheus-compatible servers locally. Put clusters `seoul` and `jeju`
on port 9090 and `busan` on 9091. From the repository root run

```sh
go run ./cmd/querier --config examples/sharded/config.yaml
```

From another terminal issue an exact lookup and a distributed aggregation.

```sh
curl -G http://127.0.0.1:9095/api/v1/query --data-urlencode 'query=up{cluster="seoul"}'
curl -G http://127.0.0.1:9095/api/v1/query --data-urlencode 'query=topk(1,sum by(job)(up))'
```

The first lookup calls only `metrics/a`. The second calls both pipelines, sums
each job across both partitions, then ranks those sums. The example binds to
loopback. For other deployments configure authentication on the acceptor and
place authorization and query rewriting on the incoming pipeline before routing.
Use leaf dispatch processors for caching. Keep labels needed for aggregation
until after the global reduction.

## Routing

Use the full pipeline IDs from the [example](../../examples/sharded/config.yaml)
as route values. The built-in `label` strategy prunes on an exact equality
in a conjunction. Multiple values may map to one target. Original predicates
remain on every subquery. If no route can be established, including absent,
unmapped, regex-only and negative-only matchers, choose one fallback.

| fallback | Behavior |
| --- | --- |
| `reject` (default) | Return an invalid argument error without calling storage. |
| `fan_out` | Query all configured targets once, with bounded parallelism. |
| `default_shard` | Set `default_shard: metrics/a` alongside `fallback` to send the query there. That backend must cover unresolved queries. |

Custom distributions can supply additional named implementations of
`Strategy` and `Policy` through `NewFactoryWithRegistry`. Implementations
receive independent query copies and sorted target IDs. Return an empty
selection to invoke the policy. Duplicate target IDs are compacted and unknown
IDs are rejected. Each target receives a separate copy of the authorized query.

## Execution and cost

- `parallelism` (default 4) caps workers per request. Leaf limits, tenant
  admission, cancellation and the parent deadline remain in force. A shard
  error cancels peer work and fails the request without fallback.
- `max_read_bytes` optionally caps cumulative HTTP response body bytes across
  all selected Prometheus, Loki and Elasticsearch targets before JSON decoding.
  Zero disables the extra cap. Retries and error bodies consume the same
  allowance. Cache hits consume no HTTP bytes. Nested connectors also charge
  the parent budget. Each concurrent read can have up to 32 KiB in flight.
  This is a byte budget, not a process memory limit. Custom HTTP backends
  can opt in with dispatcher.ReadResponseBody.
- `max_bytes` (default 64 MiB) limits the combined encoded protobuf size of
  shard responses, including labels and feedback. It is checked on each completed
  response, so retain backend limits for concurrent reads and decoding.
- `max_items` (default 100000) bounds combined input before aggregation.
  Each metric point, empty series or log record counts as one item. Configure
  per-backend response limits too, as each backend materializes its response.
- A single selected target handles the original plan. Multiple metrics targets
  execute a selector or a per-series time aggregation. The coordinator receives
  the resulting series and performs nested `sum`, `count`, `min`, `max`, `avg`
  and `topk` per evaluation timestamp with `by` or `without` grouping. This
  transfers more points than shard-local pre-aggregation, but retains every
  candidate for nested rankings and weights averages by sample count.
  Results enter the first reduction in sorted target order, with at most
  `parallelism` outstanding target responses. A slow earlier target can
  delay launching later work. Plain selections retain their output data.
  Each group and step keeps one accumulator or at most k ranked candidates.
  Ties use target ID order followed by series order. Other distributed
  expressions are rejected before dispatch.
- Log selections use a stable timestamp merge with a global request limit.
  Incomplete responses fail both exact and multi-target routes. Explicit direction
  and limit are checked against built-in log backends before fan-out.
  For multiple targets, an omitted direction becomes `backward` before each
  shard limits its candidates. Direct routes preserve the backend default.
  Set an explicit limit for a global cap. Without one, each backend applies
  its own limit. Each shard must supply enough records for
  the requested global limit. This connector does not deduplicate replicas.

## Optional partial aggregation

Set `partial_aggregation: true` on the connector only if all targets support
the same grouping, timestamp and extrema semantics and their response
processors can consume aggregated rows. Leave it off (the default) when
leaf filters depend on labels removed by aggregation.

For multiple targets the planner can send the innermost `count`, `min` or
`max` to each shard. For example, `topk(2, count by(job)(up))` sends
`count by(job)(up)` to each shard, adds the counts per job and evaluation
step, then ranks the combined counts. Empty shards contribute no rows.
Input byte and item budgets apply to returned partials. Raw `sum` and
`avg` retain global evaluation for numeric stability and correct weighting.
When ranking existing series, `topk` preserves the source identity, temporal
and group aggregations, step and explicit window boundaries. Ranking selects
points per evaluation timestamp without redefining the source windows.
Single-target routes always send the original query.


With a positive log limit K, the coordinator keeps up to K detached candidates
outside the active response window. Equal timestamps preserve target and input
order. Rejected candidates still count towards input budgets. Search metadata
covers all targets, including those with no winning records. Without a limit,
the coordinator retains and sorts the full output.

Negative search counters and totals that overflow a signed 64-bit integer
fail the query with `Unavailable`, even when the contributing records fall
outside the requested page. Missing counts stay unknown and lower bounds
remain lower bounds.
