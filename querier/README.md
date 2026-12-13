# querier

The assembly layer — the analogue of the collector's `otelcol`.

- **`Factories`** — the set of component factories compiled into a distribution
  (populated by a builder-generated `components.go`).
- **`Config`** / **`LoadConfig`** — the runtime configuration. YAML is parsed
  into an untyped tree and structurally decoded with `mapstructure` (snake_case
  keys, matching the collector's `confmap`). Components are declared under
  `acceptors` / `processors` / `dispatchers` keyed by component ID and wired into
  named pipelines under `service.pipelines`.
- **`Build`** / **`Service`** — assembles the configured pipelines and the
  acceptors that feed them, then manages their lifecycle (`Start` / `Shutdown`).

A built service owns one lifecycle. Call `Start` at most once. To restart,
build a new service. `Shutdown` is safe before startup and after rollback.
During startup, shutdown waits for startup or rollback to finish. If this
wait times out, call `Shutdown` again with a fresh context. Once cleanup
begins, the first caller supplies its deadline and later callers share the
result unless their own wait times out.

See the repository root [`config.yaml`](../config.yaml) for a fully-commented
example.

## Pipeline references

Both `LoadConfig` and `Build` validate the pipeline before creating components.
A bare type such as `queryrewrite` can use factory defaults. Declare named
instances such as `queryrewrite/team` in their component section, using
`queryrewrite/team: {}` to request defaults. Each acceptor or processor ID
can occur only once in a pipeline. To run two processors of the same type,
give them different names. Separate pipelines may reuse a processor ID.

A connector can appear on either side of a pipeline. Its ID must be distinct
from every acceptor and dispatcher ID so the wiring is unambiguous.
