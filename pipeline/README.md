# pipeline

Wires an acceptor to a dispatcher through an ordered chain of processors —
the query-side analogue of the collector's pipeline.

```
Acceptor → [Authentication extension] → [Processors] → Dispatcher → storage
                          (results flow back out
                           through the processors
                           in reverse order)
```

- **`Handler`** — `Handle(ctx, *qdata.Query) (*qdata.Result, error)`. Acceptors
  depend on this interface so they can be tested with a stub.
- **`Pipeline`** — an ordered `[]processor.Processor` terminated by a
  `dispatcher.Dispatcher`. `Handle` validates the query plan, runs the request
  path (processors in order), dispatches to storage, then the response path
  (processors in reverse). A validation or processor error on the request path
  short-circuits before the dispatcher is reached.

## Plan validation

`Handle` runs `qdata.ValidatePlan` on the client's plan before the first
processor sees it (issue #67). Every acceptor funnels through the pipeline, so
this is the one place a plan is checked for shape, and a malformed one is
rejected as `qerror.CodeInvalidArgument` instead of reaching a dispatcher —
where a zero `time_agg` window became an upstream failure, an `aggregate`
setting both `by` and `without` silently lost its `without`, and an empty
function name rendered as `(...)`.

A query carrying no plan at all is left to the dispatcher, which fails closed on
it with its own message.

A [dispatch processor](../processor#dispatch-processors) can supply the result
at its configured position in the response chain.

## Query deadline

Set `query_timeout: 10s` under a service pipeline to bound query processing
through response handling. The default is zero, which uses any caller
deadline. Connector operands share the parent deadline, and a leaf can
shorten it. Expiration returns HTTP 504 or gRPC DEADLINE_EXCEEDED.

## Authentication and authorization

Declare authenticator instances under `extensions` and enable them in
`service.extensions`. Each acceptor selects its authenticator with
`auth.authenticator`. The acceptor verifies credentials from the transport
and exposes the verified principal and tenant to the pipeline through the
request context. An optional `auth.tenant_header` selects a tenant from the
verified scope. It defaults to `X-Scope-OrgID`. A credential with one allowed
tenant can omit the header.

Configure query authorization with processors such as
[`simpleauthz`](../processor/simpleauthzprocessor). Put policy processors before
`queryrewrite` so it applies the enforcement they register, and before any
cache that can return a result. An authenticated request shares its pipeline
deadline across authentication and query processing.

See [the default config](../config.yaml) for a complete example. A legacy
`authratelimit` config with `require_bearer` or `tokens` now fails validation.
Move the tokens into a `bearertokenauth` extension and specify the identity
and tenants the tokens represent. Leave rate settings under `processors`.

## Query cost budget

Set `query_budget: {max_range: 24h, max_points: 10000, max_plan_nodes: 50}`
on a pipeline. Limits are disabled by default. Plan nodes include selectors
and operations. A range with a step counts both endpoints when aligned.
The estimated evaluation count is multiplied by the number of selectors,
including both cross-signal operands. Instant queries and ranges with no
step cost one point per selector. An exceeded limit returns HTTP 429 or
gRPC RESOURCE_EXHAUSTED and names the limit.

## Backend retries

Configure `service.backend_retries` by dispatcher ID, for example
`prometheus/primary: {max_attempts: 3, backoff: 100ms}`. One attempt
is the default. A retry is eligible for HTTP 502, 503 and 504 upstream
failures or a classified transient transport error. Validation, access
denials, other statuses, streaming queries and canceled requests are
excluded. The fixed wait and attempts share the original query context.
Executor slots should enclose the full retry loop. Debug logs report
attempt counts and final success without query data.

## Backend circuit breaker

Set `service.backend_circuit_breakers` by dispatcher ID, for example
`prometheus/primary: {failure_threshold: 3, open_for: 20s, probe_limit: 1}`.
The default is disabled. A successful backend call resets the failure count.
Backend unavailable and timeout outcomes count while the query is active.
Admission, authorization and caller cancellation do not count. The breaker
counts the final logical outcome after retries. Open circuits return HTTP 502
or gRPC UNAVAILABLE while other dispatcher IDs remain independent. After the
open interval, the first conclusive recovery probe wins. Debug logs describe
transitions and admitted probes.

## Authorization audit events

Enable `authorization_audit: true` on a service pipeline. Querier sends
`query.authorization` events through its structured logger at INFO. Route
this event type to an audit sink. The fields include a server-generated
`request_id` shared by audited connector operands, pipeline, decision, stage
reason and execution outcome. Principal, authority and tenant appear when
verified. A valid active span adds `trace_id` and `span_id` to locate the
individual decision within a trace. Use the server-generated request ID
for request identity, since trace context can come from a client. The event
excludes authorization values, raw tokens, query data and upstream error text.

## Shared tenant quotas

```yaml
service:
  shared_quota:
    redis_url_file: /run/secrets/querier-redis-url
    namespace: production
    timeout: 250ms
    tenant: {rate: 50, burst: 100}
    deployment: {rate: 500, burst: 1000}
```

Use one Redis endpoint and namespace for all replicas and pipelines sharing
the deployment ceiling. The mounted file contains a Redis connection URL.
Use `rediss://` for TLS. Redis time drives both buckets. The two token
charges are atomic, and every top-level query consumes one token from each
bucket before dispatch. Connector operands reuse the parent admission.
Over-quota requests return HTTP 429 or gRPC RESOURCE_EXHAUSTED.
Timeout or unavailability returns 502 or UNAVAILABLE and stops dispatch.
Omit `shared_quota` to use the local `authratelimit` processor where
configured. Its bucket is scoped to one processor instance.

## Query concurrency

```yaml
service:
  concurrency:
    per_tenant: 8
    backends:
      prometheus/primary: 16
    queue_size: 32
```

Caps and queue capacity are shared across pipelines in one process.
A zero tenant cap disables tenant limiting. A zero queue rejects
immediately. Otherwise a full queue returns HTTP 429 or gRPC
RESOURCE_EXHAUSTED. Queued requests use their caller or query deadline.
The parent holds one verified-tenant slot through connector execution.
Each storage call takes its configured backend slot. Cache hits only
take a tenant slot. Slots release after active work ends. A freed slot goes directly
to the oldest waiter for the same tenant or backend. Canceling a waiter
removes it from the shared queue without losing a slot.

## Query telemetry

Set `service.telemetry: true` to export traces and metrics through OTLP
gRPC. Configure the collector with `OTEL_EXPORTER_OTLP_ENDPOINT` and the
standard OTLP exporter variables. Metrics include `querier.query.requests`,
`querier.query.stage.duration` (seconds, including tenant and backend
admission latency when configured), `querier.query.in_flight`, and
`querier.query.cache.lookups`. Only fixed stage and outcome labels are used.
Inbound W3C trace context is propagated into pipeline and connector spans.
Query payloads, identity values and error strings are omitted from telemetry.

A dispatcher returning neither a result nor an error counts as unavailable, including during recovery probes.
