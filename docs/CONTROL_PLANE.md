# Control Plane

The control plane is a local embedded HTTP server inside the DBLog process for
reading runtime state and submitting dump or repair requests.

## 1. Purpose and scope

The server exposes DBLog-owned runtime state and a bounded set of operator
actions without requiring direct database inspection or log scraping.

Included in this release:

- runtime snapshot, health, detailed status, persisted schemas, and schema issues,
- curated metrics,
- event summary, recent events, and per-table event drill-down,
- request listing and request detail,
- request submission,
- source flow-control and backpressure visibility for the live runtime.

The control plane does not expose `pause`, `resume`, or `cancel` endpoints. To
pause ingest, stop the DBLog process. To resume, start it again. The embedded
state store is crash-safe (see §8), so a restart picks up at the last completed
chunk without re-reading data from the source.

Out of scope:

- remote or multi-host control,
- internet-facing authn/authz,
- durable event-history storage for the UI.

## 2. Exposure model

- the operator-facing control plane is **local-only**,
- host-run examples should bind directly to loopback (`127.0.0.1` by default),
- the packaged Docker example binds `0.0.0.0` inside the container so Docker
  port publishing works, but publishes `127.0.0.1:8085` on the host,
- remote or internet-facing exposure is out of scope,
- it is disabled by default until enabled,
- request handling uses a bounded executor plus a bounded request-body size
  limit rather than an unbounded cached thread pool or unbounded body reads,
- browser and loopback guards reject `POST /api/v1/requests` without
  `Content-Type: application/json` (`415 unsupported_media_type`), reject
  requests carrying a foreign `Origin` or `Sec-Fetch-Site: cross-site`
  (`403 forbidden`), and check the `Host` header against DNS rebinding
  (`403 forbidden`): with `dblog.control-plane.allow-non-loopback=false` it
  must be a loopback name or address; with `allow-non-loopback=true` it may
  also be an IP literal (IPv4 or bracketed IPv6) or a name listed in
  `dblog.control-plane.allowed-hosts` (case-insensitive, port ignored, default
  empty). Every other DNS name is rejected, so a browser page cannot reach the
  published `127.0.0.1:8085` port of the Docker example through a rebound
  name. A request without a `Host` header is not checked. CLI clients that
  omit `Origin` and send `Content-Type: application/json` work unchanged,
- an `Origin` is accepted only when its host equals the `Host` header's host
  and its port matches; an `https://` origin on the default port also matches a
  `Host` without a port, so a same-origin browser request through a
  TLS-terminating proxy that forwards the browser's `Host` (and whose name is
  listed in `allowed-hosts`) is accepted,
- it exposes a single versioned API rooted at `/api/v1`.

Namespaces:

- `/api/v1/runtime`
- `/api/v1/requests`
- `/api/v1/metrics`
- `/api/v1/events`

## 3. Request lifecycle semantics

Durable request states:

- `QUEUED`
- `ACTIVE`
- `COMPLETED`
- `FAILED`

Supported operator actions:

- submit

Important semantics:

- new submissions start as `QUEUED`,
- the runtime transitions work to `ACTIVE`,
- `COMPLETED` and `FAILED` are terminal,
- chunk-level progress is persisted at batch boundaries, so a process restart
  resumes `ACTIVE` work from the last completed chunk without re-reading.
- on PostgreSQL a dump or repair request can wait without progress while
  transactions DBLog already read from the log are not yet visible to new
  reads, for example while commits wait for a synchronous standby. The request
  keeps its state and is retried ([adapters/postgres.md](adapters/postgres.md#commit-visibility)).

### 3.1 Terminal-state retention

The state store keeps every request durably until a newer `COMPLETED` request
supersedes it. This bounds the on-disk request log without losing useful
operator history.

- when a `TABLE` request reaches `COMPLETED`, every earlier terminal-state
  (`COMPLETED` or `FAILED`) `TABLE` and `PRIMARY_KEYS` request that targets the
  same `(databaseName, schemaName, tableName)` is pruned from the state store
  atomically, including any dependent rows in the primary-key, missing-key, and
  chunk-progress tables.
- when a `PRIMARY_KEYS` request reaches `COMPLETED`, every earlier
  terminal-state `PRIMARY_KEYS` request for that same table is pruned, while
  prior `TABLE` history for that table is preserved.
- when an `ALL_TABLES` request reaches `COMPLETED`, every prior terminal-state
  `ALL_TABLES` request is pruned.
- `ALL_TABLES` pruning does not delete `TABLE` or `PRIMARY_KEYS` history, and
  table-scoped completions do not delete `ALL_TABLES` history.
- pruning is gated on `COMPLETED` only, so a `FAILED` request never deletes
  history. Failures stay visible until a superseding successful completion
  replaces them.
- the just-completed request itself is preserved, and `ACTIVE` requests are
  never touched even when their sequence number is older.

Because of that pruning, `GET /api/v1/requests` is not a durable audit trail of
every request ever submitted. It holds live and most-recent terminal state keyed
by scope and table, so export historical entries (including `PRIMARY_KEYS`
missing-key results before a later `TABLE` dump completes) if you need long-term
records.

## 4. Availability and state-store requirements

HTTP request submission requires:

- request submission to be available from the current runtime,
- that runtime to have started with an explicit sink configuration (DBLog does
  not auto-install an implicit discard sink),
- an H2 driver on the runtime path,
- one resolved state path from:
  - `dblog.runtime.state-path`
  - `dblog.scenario.state-path`

## 5. Endpoint families

### 5.1 Runtime

Use the runtime endpoints for:

- compact runtime summary,
- health probes,
- more detailed status,
- persisted schemas and schema issues,
- source flow-control visibility such as bounded queue depth, paused source
  fetching, and pressure diagnosis.

Relevant runtime properties for the local HTTP server include:

- `dblog.control-plane.executor-max-threads`
- `dblog.control-plane.executor-queue-capacity`
- `dblog.control-plane.max-request-body-bytes`

### 5.2 Requests

Use the request endpoints for:

- filtered request listings,
- request detail,
- new request submission.

HTTP shape rules:

- DBLog assigns the durable numeric `requestId` when a submission is accepted,
- `ALL_TABLES` submissions must not include `table` or `primaryKeyLiterals`,
- `TABLE` submissions must include `table` and must not include `primaryKeyLiterals`,
- `PRIMARY_KEYS` submissions must include `table` plus at least one `primaryKeyLiterals` value,
- malformed request shapes are rejected with `400 bad_request` instead of being durably queued.

For `PRIMARY_KEYS` submissions, the control plane accepts
`primaryKeyLiterals` as strings. DBLog canonicalizes those strings against the
selected table schema before targeted-repair reads bind typed JDBC primary-key
parameters.

A valid `PRIMARY_KEYS` request can complete even when one or more requested
source rows are absent. In that case DBLog records those keys in
`missingPrimaryKeyLiterals` on the completed request.

Primary-key literal shapes:

- single-column primary keys use plain string literals such as `42`,
- composite primary keys use canonical `{column=value,...}` strings or positional
  tuple strings such as `(tenant-a,42)`.

Composite literals reserve `\`, `,`, `=`, `{`, and `}`. Prefix a reserved
character with `\`. Write `\\` when the primary-key value contains a literal
backslash. For example, a value `north,west` is written as
`{external_id=north\,west}`, while `folder\record` is written as
`{external_id=folder\\record}`. The same escaping rules apply to positional
tuple values. A dangling final escape is malformed and is rejected with HTTP
`400 bad_request` rather than being queued. DBLog accepts both composite input
forms, but canonical output always uses the named `{column=value,...}` form.

The `table` object mirrors the internal three-part `TableId`. For PostgreSQL,
`databaseName` is the physical database name and `schemaName` is the schema
name. For MySQL, `databaseName` is the logical DBLog source id and
`schemaName` is the physical source database name. `tableName` remains the
physical table name for every adapter.

If a `PRIMARY_KEYS` submission names a table outside the runtime's persisted
captured-schema set or fails schema-aware literal canonicalization at submission
time, the control plane rejects it synchronously with `400 bad_request` and does
not durably queue a request row. If a previously persisted `PRIMARY_KEYS`
request later loses its schema or fails typed JDBC binding during execution, the
runtime marks that request `FAILED`.

A `TABLE` submission naming a table outside the runtime's captured-schema set is
accepted with `201` and later marked `FAILED` asynchronously by the runtime. In
all of these cases, the bad request does not bring down the DBLog runtime host.

### 5.3 Metrics and events

Use these endpoints for curated DBLog-owned observability:

- `/api/v1/metrics`
- `/api/v1/events/summary`
- `/api/v1/events/recent`
- `/api/v1/events/tables/{tableDisplayName}`

Pressure interpretation:

- if the sink is retrying, the control plane should describe that as sink
  unavailability rather than generic slowdown,
- if MySQL source fetching is paused because the bounded source queue is
  full while the sink is still up, the control plane should describe that as
  sink slowdown or inbound pressure exceeding current apply throughput,
- PostgreSQL remains direct-poll rather than queue-prefetch based, so sink
  slowdown shows up through blocked sink-apply state rather than a source-queue
  stall.

Operator-facing event views hide internal watermark/heartbeat activity.

### 5.4 Educational tap

> **Never enable the tap in production.** When a subscriber falls behind,
> TCP backpressure blocks the DBLog pump thread so a local TUI can visualize
> the watermark algorithm step by step. Running it against a live workload
> will stall CDC under any subscriber slowdown.

When `dblog.tap.enabled=true`, the control plane mounts `GET /api/v1/tap/stream`
as chunked NDJSON for one subscriber at a time. A new connection displaces any
in-flight reader (TCP-like last-wins semantics) after writing one best-effort
terminal `tap.displaced` line before closing the old stream, so displaced
clients can stop auto-reconnecting without evicting the newer subscriber. Each
active reader pins one executor thread until disconnect, detecting server
shutdown via clean EOF.
TCP flow control stalls the pump whenever a reader slows down, which is how
step mode pauses DBLog.

The startup WARN means only that the educational tap is enabled. Actual
tap-induced pump blocking is surfaced separately:

- server logs emit one `DBLog tap queue is full ...` WARN per tap queue
  lifetime when the queue first fills and the pump blocks,
- the tap stream emits `stream.standby` after
  `dblog.tap.standby-threshold-ms`, then `stream.resumed` after the
  HTTP writer catches up,
- tap `stream.heartbeat` events include `queue_depth` and
  `queue_capacity` for the tap queue.

`/api/v1/runtime/status` `sourceFlowControl.queueDepth` is source-log
flow-control state, not tap HTTP stream queue health.

Every envelope carries `run_id`. Subscribers use it to detect a new run
(process restart) without relying on a handshake event.

The route returns `503 tap_not_enabled` when `dblog.tap.enabled=false`.
Startup fails when `dblog.tap.enabled=true` and `dblog.control-plane.enabled=false`,
because only this route drains the tap queue and the pump would block for good.

Relevant config:

| property                           | default | notes                                                       |
|------------------------------------|---------|-------------------------------------------------------------|
| `dblog.tap.enabled`                | `false` | master toggle. Off by default.                              |
| `dblog.tap.queue-capacity`         | `65536` | bounded queue between pump and HTTP writer                  |
| `dblog.tap.standby-threshold-ms`   | `1000`  | how long the producer must block before `stream.standby`    |
| `dblog.tap.heartbeat-interval`     | `2s`    | idle heartbeat cadence (any Spring-parseable Duration)      |

#### Source of truth for event shape

The per-kind JSON Schemas under `docs/schema/events/` are the authoritative
wire contract. The Java event POJOs under
`src/main/java/io/github/aandreakis/dblog/tap/generated/` are
generated from those schemas via `./gradlew generateTapSchemaClasses` and
committed to the repo. The generator is manual-only and deterministic.
External consumers (Rust via `typify`, TypeScript via `quicktype`, etc.)
point their own codegen at `docs/schema/tap-event.schema.json`, which is
the `oneOf` union of the per-kind files.

Field inclusion follows Jackson's `@JsonInclude(NON_NULL)` convention. Optional
fields are **omitted** from the wire when their value is not applicable, not
emitted as explicit `null`. Consumers should treat the absence of an optional
field as equivalent to "not applicable here". The only exception is `seq` on the
three out-of-band kinds (`stream.standby`, `stream.resumed`, and
`tap.displaced`), which is emitted as explicit `null` because those events are
published out of band by the HTTP writer thread and therefore do not carry a
pump-assigned sequence number (see §5.4 *Envelope* below).

#### Envelope

Every tap event starts with the same six envelope fields in this order:

| field       | type            | notes                                                                 |
|-------------|-----------------|-----------------------------------------------------------------------|
| `v`         | integer         | Tap schema version. Always `1` in the current runtime.                |
| `seq`       | integer or null | Monotonic per-run sequence. `null` for the three out-of-band kinds.   |
| `ts`        | string          | ISO-8601 UTC with six fractional-second digits (microseconds).        |
| `run_id`    | string          | DBLog runtime run id. Changes across a process restart.               |
| `source_id` | string          | `dblog.source.id` from runtime config.                                |
| `kind`      | string          | One of the 15 event kinds listed below.                               |

`seq` is monotonically increasing across all non-out-of-band events for a
given `run_id`. A reader can gap-detect by comparing successive `seq`
values. Out-of-band events (`stream.standby`, `stream.resumed`, and
`tap.displaced`) do not consume sequence numbers because they are written
directly by the HTTP writer thread without passing through the pump's per-batch
buffer.

#### Event catalog

Fifteen event kinds, grouped by what they observe:

| kind                    | summary                                                                                               |
|-------------------------|-------------------------------------------------------------------------------------------------------|
| `cdc`                   | One CDC row change observed on the source change stream.                                              |
| `sink.event`            | One event appended to a sink delegate, post reconciliation. Emitted once per sink per event.         |
| `watermark.written`     | DBLog wrote a LOW or HIGH watermark row on `dblog_meta.watermarks`.                                   |
| `watermark.received`    | The reconciler observed the LOW or HIGH watermark token come back on the source change log.          |
| `chunk.selected`        | A chunk SELECT finished inside the open watermark window.                                             |
| `chunk.collision`       | A CDC event read after log reading paused for the window, and before its HIGH watermark, caused a PK removal from the chunk refresh buffer. |
| `chunk.completed`       | HIGH watermark observed, refresh rows emitted, chunk acknowledged.                                    |
| `chunk.aborted`         | Active watermark window aborted before HIGH watermark completed (best-effort non-blocking emit).      |
| `checkpoint.advanced`   | Buffered streaming checkpoint rolled forward.                                                         |
| `request.transition`    | A dump request's durable state changed.                                                               |
| `error`                 | A fail-closed runtime boundary was hit.                                                               |
| `stream.heartbeat`      | Liveness plus queue-depth sample. Emitted on batch commits when the heartbeat interval has elapsed.   |
| `stream.standby`        | Producer has blocked on a full queue for at least `dblog.tap.standby-threshold-ms`. Out of band.      |
| `stream.resumed`        | Producer is no longer blocked. Out of band.                                                           |
| `tap.displaced`         | Best-effort terminal notice (`reason`) emitted before closing a subscriber displaced by a newer client. Out of band. |

See the per-kind schema files for the full field catalog and required /
optional split:

- `docs/schema/events/cdc-event.schema.json`
- `docs/schema/events/sink-event.schema.json`
- `docs/schema/events/watermark-written.schema.json`
- `docs/schema/events/watermark-received.schema.json`
- `docs/schema/events/chunk-selected.schema.json`
- `docs/schema/events/chunk-collision.schema.json`
- `docs/schema/events/chunk-completed.schema.json`
- `docs/schema/events/chunk-aborted.schema.json`
- `docs/schema/events/checkpoint-advanced.schema.json`
- `docs/schema/events/request-transition.schema.json`
- `docs/schema/events/error-event.schema.json`
- `docs/schema/events/stream-heartbeat.schema.json`
- `docs/schema/events/stream-standby.schema.json`
- `docs/schema/events/stream-resumed.schema.json`
- `docs/schema/events/tap-displaced.schema.json`

#### Checkpoint reason vocabulary

The `reason` field on `checkpoint.advanced` is one of the four canonical
strings defined by the schema enum. The `BufferedCheckpointDispatcher`
calls into the tap with its own internal labels which the tap normalizes
as follows:

| dispatcher label            | tap `reason` |
|-----------------------------|--------------|
| `null`                      | `count`      |
| `batched-threshold`         | `count`      |
| `batched-time`              | `time`       |
| `stage-end`, `shutdown`     | `boundary`   |

The schema enum also permits `bytes`, reserved for future use. Any
dispatcher label the tap does not recognize is treated as a runtime
contract violation, and the tap raises `IllegalStateException` rather than
emitting a wire value that the schema would reject. Adding a new
dispatcher label therefore requires extending both the switch in
`ActiveTap#normaliseCheckpointReason` and the reason enum in
`checkpoint-advanced.schema.json` in the same change, then regenerating
the POJOs.

#### Delivery semantics

At-most-once per subscriber. There is a narrow window between
`queue.poll(...)` and a successful `out.write(...) + out.flush(...)` in
which a line has been dequeued but not yet written to the socket. If the
client disconnects in that window the line is dropped. A reconnecting
reader starts from wherever the queue head is at the time of reconnection
rather than replaying. Providing exactly-once delivery per attached
subscriber would require a peek-then-commit inversion, which is deferred
until a concrete consumer requirement exists.

The feature is source-available only as a teaching artifact and is not
supported for production use.

## 6. HTTP polling targets

The control plane is **polling-first** rather than push-first. Operator
tooling (curl scripts, dashboards, monitoring agents) should poll these
endpoints on a reasonable cadence rather than expecting server-pushed updates.

Recommended polling targets include:

- `/api/v1/runtime`
- `/api/v1/runtime/status`
- `/api/v1/metrics`
- `/api/v1/events/summary`
- `/api/v1/events/recent`
- `/api/v1/requests`

## 7. Error model

Common HTTP error classes:

- `400 bad_request` for malformed JSON or invalid query values,
- `403 forbidden` for foreign `Origin`, `Sec-Fetch-Site: cross-site`, or
  non-loopback `Host` headers when loopback-only mode is active,
- `404 not_found` for unknown request ids or unmatched routes,
- `405 method_not_allowed` for wrong HTTP methods,
- `413 request_too_large` when the request body exceeds the configured
  `dblog.control-plane.max-request-body-bytes` limit,
- `415 unsupported_media_type` when `POST /api/v1/requests` does not declare
  `Content-Type: application/json`,
- `503 service_unavailable` for missing state-store/configuration requirements or
  unavailable request-submission infrastructure,
- `500 internal_error` for unexpected internal failures.

Use this document and the current server/test code for exact endpoint paths,
query parameters, request bodies, and response envelopes.

## 8. Pausing and resuming DBLog

DBLog does not expose operator pause/resume/cancel endpoints. The equivalent
operation is a **process restart**:

- to pause ingest, stop the DBLog process (SIGTERM or SIGKILL, both being safe),
- to resume, start the DBLog process again against the same state path.

The embedded state store persists enough progress at chunk boundaries for a
fresh process to resume where the previous one stopped:

- stream checkpoints are flushed at batch boundaries, so streaming resumes from
  the last acknowledged source position rather than from the start,
- in-flight dumps resume at the last completed chunk. Rows already emitted are
  not re-emitted from the source, and the reconciliation algorithm still holds
  because low/high watermark rows sit in the ordinary source log,
- requests that were `ACTIVE` at the moment of the kill remain `ACTIVE` in the
  durable state store and the restarted process picks them up on its next
  coordinator poll,
- `COMPLETED` and `FAILED` requests are terminal and unaffected by restart.

A restart is not a hard preemption of the in-flight batch that was executing
when the process died. Any events that had already been written to the sink
and checkpointed remain durable, and the next process re-runs the watermark
window for the chunk that was in flight. Sinks must therefore be idempotent at
the `(tableDisplayName, primaryKey, sourcePosition)` grain, which is the same
contract already assumed by the at-least-once delivery model.

To cancel a request, either stop DBLog and prune the row from the durable
state store directly, or accept that the request will complete on its own
(dumps are bounded by the source's current row count).
