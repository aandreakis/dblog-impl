# Operation

Use this runbook to configure, run, monitor, and troubleshoot DBLog. If you are
trying to get one real sync run working quickly, start with one of the
canonical demo scripts under `scripts/demo/` (see §7), then use this file as the
deeper operator guide.

For semantic guarantees and fail-closed boundaries, use `README.md`, §6.2 in
this file, plus the Javadocs on the key source types under `src/main/java`
(`TableSchema`, `WindowReconciler`, `DefaultDumpWindowCoordinator`,
`DumpTableProgress`, `CheckpointFlushPolicy`, and `ControlPlaneCommandService`).
For a compact supported-source summary, see `README.md`.
For control-plane semantics and payload guidance, use `docs/CONTROL_PLANE.md`.

## 1. Choose a boot mode

Supported boot modes:

| Mode | Purpose | Typical use |
| --- | --- | --- |
| `runtime` | Long-running replication host | Local demos and real replication runs |
| `scenario` | Proof/fault-injection harness | Verification and adversarial testing |
| `startup-check` | One-shot startup validation | Smoke checks and preflight-only runs |

For normal replication, use:

```properties
dblog.boot-mode=runtime
```

## 2. Minimal runtime shape

Every runtime deployment needs:

```properties
dblog.boot-mode=runtime
dblog.runtime.state-path=/path/to/state
dblog.source.adapter=mysql|postgres
dblog.source.id=your_source_id
dblog.source.tables[0]=schema_or_database.table
```

`dblog.runtime.state-path` is the H2 database-file prefix, not a directory.
Given `dblog.runtime.state-path=/path/to/state`, H2 writes the data file at
`/path/to/state.mv.db` and the trace file at `/path/to/state.trace.db`. To
reset state between runs, remove `/path/to/state*`. Running `rm -rf /path/to/state`
(treating it as a directory) leaves the real state file behind. The same
shape applies to `dblog.scenario.state-path`.

Then add the adapter-specific source properties.
DBLog also requires at least one explicit sink configuration for `runtime` and
`startup-check`. It does not auto-install an implicit discard sink.

### 2.0 JVM defaults for the packaged container path

The repo `Dockerfile` sets a production-oriented default `JAVA_TOOL_OPTIONS`
for the packaged container runtime:

- `-XX:+UseG1GC`
- `-XX:InitialRAMPercentage=25.0`
- `-XX:MaxRAMPercentage=65.0`
- `-XX:+HeapDumpOnOutOfMemoryError`
- `-XX:HeapDumpPath=/var/lib/dblog/state/heapdump.hprof`
- `-XX:+ExitOnOutOfMemoryError`
- `-Xlog:gc*:stdout:time,uptime,level,tags`
- `-XX:StartFlightRecording=filename=/var/lib/dblog/state/runtime.jfr,settings=profile,maxage=30m,maxsize=256m,dumponexit=true`

Practical effect for the shipped packaged example:

- heap sizing follows container memory instead of a hard-coded `-Xmx`,
- GC logs go to stdout/stderr with timestamps,
- OOM exits fail fast and produce a heap dump under the mounted state path,
- a rolling profile JFR is written to `/var/lib/dblog/state/runtime.jfr`.

The host-run `./gradlew bootRun` examples still use the host JVM defaults unless
you export your own `JAVA_TOOL_OPTIONS` or run `java -jar` with explicit flags.

### 2.1 MySQL runtime properties

Canonical MySQL source properties:

```properties
dblog.source.adapter=mysql
dblog.source.id=my_mysql_source
dblog.source.tables[0]=app.sample_orders
dblog.source.mysql.jdbc-url=jdbc:mysql://host:3306/app
dblog.source.mysql.username=dblog
dblog.source.mysql.password=dblog
dblog.source.mysql.hostname=host
dblog.source.mysql.port=3306
dblog.source.mysql.server-id=223401
```

Optional MySQL runtime tuning:

- `dblog.source.mysql.connect-timeout`
- `dblog.source.mysql.source-event-queue-capacity`
- `dblog.source.mysql.retry-log-connection-loss`
- `dblog.source.mysql.reconnect-backoff`

DBLog ships no typed TLS configuration. See `docs/adapters/mysql.md` for the full picture.
In short, the binlog client cannot negotiate TLS, so a server with
`require_secure_transport=ON` is unsupported by the shipped DBLog.

### 2.2 PostgreSQL runtime properties

Canonical PostgreSQL source properties:

```properties
dblog.source.adapter=postgres
dblog.source.id=my_postgres_source
dblog.source.tables[0]=demo.sample_orders
dblog.source.postgres.jdbc-url=jdbc:postgresql://host:5432/app
dblog.source.postgres.replication-jdbc-url=jdbc:postgresql://host:5432/app
dblog.source.postgres.database-name=app
dblog.source.postgres.username=dblog
dblog.source.postgres.password=dblog
dblog.source.postgres.publication-name=my_pub
dblog.source.postgres.slot-name=my_slot
```

Use a dedicated runtime role rather than the `postgres` superuser. With the
default DBLog-managed publication and slot settings, that role needs logical
replication privileges, write access to `dblog_meta`, and ownership of every
captured table so PostgreSQL permits DBLog to create or repair the explicit
publication. One-time setup, fixture reset, and emergency cleanup can still use
an administrator connection out of band.

Optional PostgreSQL runtime tuning:

- `dblog.source.postgres.publication-ownership`
- `dblog.source.postgres.slot-ownership`
- `dblog.source.postgres.status-interval`
- `dblog.source.postgres.retry-log-connection-loss`
- `dblog.source.postgres.reconnect-backoff`

DBLog ships no typed TLS configuration. If you need TLS, append the standard pgJDBC
parameters (`sslmode`, `sslrootcert`, `sslcert`, `sslkey`) to both `jdbc-url` and
`replication-jdbc-url` directly (see `docs/adapters/postgres.md`).

## 2.3 What a minimal successful startup looks like

For a healthy runtime startup, expect all of the following:

- the process starts with `dblog.boot-mode=runtime`,
- the configured state path is created or reused successfully,
- source preflight passes for the chosen adapter,
- the runtime logs show the application has started,
- if the control plane is enabled, `GET /api/v1/runtime` becomes reachable,
- `GET /api/v1/runtime/health` reports `UP`,
- `GET /api/v1/runtime/status` shows a healthy source component and, if
  enabled, a healthy sink component.

Fail-fast startup boundary:

- the embedded H2 state-store schema is treated as fixed for the current repo
  build. DBLog has no general H2 schema migration or version negotiation; the
  only in-place step is the primary-key descriptor column widening described
  in §9.1.1.

## 2.4 Full-table dump scope note

For `TABLE` and `ALL_TABLES` dump requests, the current runtime captures the
table's maximum primary key before the first chunk of that table is coordinated.

Practical effect:

- later chunk reads stop at that captured upper bound,
- rows inserted above that bound are left to the live log path rather than being
  pulled into the in-flight full-table scan,
- the table scan finishes when no more rows remain inside that captured
  request-scoped primary-key frontier.

## 2.4.1 Throttling dump chunk reads

The DBLog paper names chunk-selection throttling as a production requirement
for large-table dumps against hot sources. This implementation exposes
two levers for that today and **does not ship a runtime rate limiter**:

- `chunkSize` controls rows per chunk SELECT. Lower values reduce per-SELECT
  load on the source primary-key index, while higher values reduce coordination
  overhead. Tune per source, per table family.
- Process-level start and stop. Killing the DBLog process is safe because
  chunk-level progress is persisted at batch boundaries, so a restart resumes
  `ACTIVE` requests from the last completed chunk without source-side
  re-reading (see `docs/CONTROL_PLANE.md` §8).

Unsupported throttling options:

- `chunksPerSecond` / `rowsPerSecond` config-level rate limiter,
- adaptive throttling driven by source CPU / IO feedback,
- inter-chunk delay knob,
- operator pause / resume / cancel endpoints on running requests.

If you need sustained throttling against a hot source, combine a smaller
`chunkSize` with process restarts (stop the DBLog process during peak hours,
start it again off-peak). A future configuration-level rate limiter would be a
design decision beyond the current scope of this implementation.

## 2.4.2 Heap sizing for committed transactions and dump chunks

Both live-runtime adapters buffer one committed source transaction in heap before
handing it to the sink in a single `sink.appendEvents` call. The PostgreSQL
pgoutput session accumulates events in `PostgresTransactionStreamingSession`
until the `COMMIT` message arrives, whereas the MySQL binlog session does the
same between `BEGIN` / `Gtid` and `Xid` / `COMMIT`.

During an open dump or targeted-repair watermark window (`LOW` to `HIGH`),
`WindowReconciler` holds only the active chunk's selected rows in memory (at
most `dblog.chunk.size` rows, default `100`) and streams each incoming committed
`LOG` transaction directly to the sink as it arrives while keeping the durable
source checkpoint pinned at the pre-window boundary until `HIGH` completes.
In-window cross-table traffic therefore does **not** accumulate in heap across
transactions.

Peak retained event memory is bounded by the largest single committed source
transaction plus the configured dump chunk size:

```
-Xmx >= (largest_expected_tx_events + dblog.chunk.size) * 4 KB * 1.5
```

Because `dblog.chunk.size` is typically `100` to `10 000` rows (~0.4 MB to
40 MB), heap sizing in practice is governed by `largest_expected_tx_events`.

### 2.4.2.1 Observed retained footprint

Empirical measurements against the PostgreSQL adapter on a typical four-column
`(id BIGINT, name TEXT, status TEXT, updated_at TIMESTAMPTZ)` schema:

| single-tx rows | observed peak heap | converge time |
| --- | --- | --- |
| 50 000 | ~430 MB | 3 s |
| 200 000 | ~855 MB | 6 s |
| 1 000 000 | ~4.0 GB | 45 s |

That works out to roughly **4 KB of retained heap per in-flight `ChangeEvent`**
under G1 with default settings. Wider rows (long strings, large blobs) push
this up, and narrower rows bring it down. Treat 4 KB/event as an
order-of-magnitude planning figure, not a guarantee.

### 2.4.2.2 Failure mode when single-transaction heap is exceeded

Today there is no configurable cap on a single source transaction's event count.
A single source transaction large enough to exhaust `-Xmx` produces
`java.lang.OutOfMemoryError: Java heap space` inside the pgoutput or binlog
decode path and exits the JVM (`-XX:+ExitOnOutOfMemoryError` in the packaged
container). Durable state persisted before the oversized transaction remains
intact (checkpoint, dump progress, request status), so restarting with a larger
`-Xmx` resumes cleanly from the last durable checkpoint and chunk boundary.

If your workload includes occasional very large transactions (bulk inserts,
`DELETE FROM ...`, bulk `UPDATE`), either size `-Xmx` for the worst case or
route those through application-level chunking at the source.

## 2.4.3 Watermark-window timeouts and missing-watermark escalation

Open dump and targeted-repair watermark windows enforce three runtime bounds:

```properties
dblog.runtime.transaction-wait-timeout=30s
dblog.runtime.max-window-duration=5m
dblog.runtime.max-consecutive-window-timeouts=5
```

- `dblog.runtime.transaction-wait-timeout` (default `30s`, must be `> 0`) bounds
  idle time waiting for the next committed source transaction inside an open
  window. Each received transaction resets this idle timer so multi-transaction
  bursts ahead of `HIGH` continue making progress.
- `dblog.runtime.max-window-duration` (default `5m`, or the
  `transaction-wait-timeout` when that is longer; an explicit value must be
  `>= dblog.runtime.transaction-wait-timeout`) bounds total source log-wait time
  after `openWindow` returns while waiting for `HIGH`, even if continuous
  unrelated table traffic or heartbeats arrive on every poll. SQL chunk-read
  duration inside `openWindow` is governed separately by the JDBC
  `networkTimeout`, and in-window sink or tap apply latency is tracked
  separately from the source log-wait budget.
- `dblog.runtime.max-consecutive-window-timeouts` (default `5`, `0` disables
  escalation) bounds how many consecutive window timeouts a request may hit
  without completing a window. Between retry attempts, DBLog defers opening the
  next window with exponential backoff (`1s` up to `30s`) so live CDC streaming
  can drain replication backlog and advance `STREAM_CHECKPOINT`. If a window
  still times out `max-consecutive-window-timeouts` times in a row (for example
  because `dblog_meta.watermarks` was omitted from a `USER_MANAGED` PostgreSQL
  publication or excluded by MySQL binlog filters), DBLog aborts the active
  chunk boundary, transitions that request to `FAILED` with a diagnostic reason,
  and continues live CDC streaming.

## 2.5 Deployment posture and high availability

This implementation runs as a **single-process CDC runtime**. It is not a
clustered, multi-instance, leader-elected system, and it does not ship a lease,
fence token, or takeover protocol. The DBLog paper describes an active-passive
deployment coordinated by Zookeeper, whereas this implementation runs as a
single process.

What the code does provide:

- `SourceOwnershipRepository` records a single owning `sourceId` in the local
  state store on first claim. A second process started with a **different**
  `sourceId` pointing at the same state store crashes at startup with
  `IllegalStateException`.
- The default H2-backed state store file is held with an exclusive file lock,
  so two processes on the same host cannot open the same state store
  concurrently. A second process fails to start rather than silently corrupting
  state.

What the code does **not** provide:

- No liveness detection. If the owning process dies without shutdown, the
  owning-source-id row sits forever. A replacement process with the *same*
  `sourceId` can restart and resume, but there is no automated takeover.
- No lease / fence-token protection. If two processes somehow both connect to
  the same upstream (e.g. a DBA-induced state-store copy, or the H2 file lock
  is defeated), each will independently read the source replication stream and
  emit events. Downstream sinks that are not idempotent will see duplicates.
- No passive-standby process. Any standby you run is a fresh cold start, not a
  hot-failover replica.

### Recommended operational patterns

For production-like deployments that need resilience, pair DBLog with an
external single-instance supervisor. Representative choices:

- **Kubernetes.** Use a `Deployment` with `replicas: 1` and a `RollingUpdate`
  strategy (or a `StatefulSet` if you want stable network identity plus a
  PersistentVolume for the H2 file). Let the pod controller handle restart. If
  you need hot failover, front it with a k8s lease-based leader-elector
  sidecar that holds a lease external to DBLog and only starts the DBLog
  process while it holds the lease.
- **systemd.** Use a `Restart=always` unit with `StartLimitBurst=`. Pair with
  `RuntimeDirectory=` for the state store.
- **Nomad.** Use a single-count job with `restart { attempts = ... }`.
- **Docker Swarm / ECS.** Use a single-replica service with a restart policy.

If the supervisor needs to discover the OS-assigned control-plane port (e.g. when
`dblog.control-plane.port=0`), use `dblog.control-plane.port-file` (see §5.1).

Two instances accidentally pointed at the same source with the same
`sourceId` produces duplicate events on the sink. The JDBC apply sink is
idempotent via upsert-on-primary-key and will absorb duplicates at the cost of
redundant writes. The NDJSON sink is **not** idempotent and will emit both
copies to the output file. If your pipeline downstream of DBLog is not
idempotent, treat "single live instance per sourceId" as a hard operational
invariant enforced by the supervisor.

### Implementing HA in-process later

Adding real HA to DBLog would require, at minimum, a lease table with TTL and
monotonic fence tokens, fence-token checks on every state-store write, a
renewal thread, a graceful release on shutdown, and tests for expiry, takeover,
and stale-fence rejection. This is a meaningful project, not a small patch. If
it lands, it will be behind a configuration flag and the single-process
posture above will remain the default.

## 3. Source prerequisites

### 3.1 PostgreSQL

PostgreSQL runtime requirements:

- captured tables must use `REPLICA IDENTITY FULL`
- the configured publication/slot contract must be valid for the captured set
- the metadata tables must be writable and visible on the same logical stream
- the runtime role must satisfy the privilege and ownership contract documented
  in `docs/adapters/postgres.md`
- every writer of a captured table must be in the logical stream. On
  PostgreSQL 16 and later, changes applied under a replication origin (for
  example by a logical-replication subscription) are not streamed and are
  outside DBLog's guarantees

**Slot lifecycle is an operator responsibility.** DBLog creates the logical
replication slot on first run, reuses it across restarts, and never drops it,
matching Debezium's default posture. A decommissioned DBLog process leaves
its slot active on the source. Without cleanup the server accumulates WAL
indefinitely and will eventually exhaust disk. The `max_slot_wal_keep_size`
server setting (PG13+) is the recommended safety net. For cleanup procedures,
health monitoring queries, and the relationship between slot health and the
runtime's slot-feedback WARN log, see the slot lifecycle section in
`docs/adapters/postgres.md`.

### 3.2 MySQL

MySQL runtime requirements:

- binary logging enabled
- `binlog_format=ROW`
- `binlog_row_image=FULL`
- one actual MySQL database per runtime request
- a unique replication `serverId`

## 4. Sinks and target apply

### 4.1 NDJSON

Enable NDJSON to stdout:

```properties
dblog.sink.ndjson.stdout=true
```

Enable NDJSON to file:

```properties
dblog.sink.ndjson.path=/path/to/events.ndjson
```

#### 4.1.1 Durability characteristics (not production-grade)

The NDJSON sink is intended for **debugging, CDC stream inspection, and local
demos**, not production event delivery. It does not fsync or rotate files, so
do not treat the output file as a durable audit log.

What DBLog does on write:

- Encodes the whole batch (one JSON document plus `\n` per event) and writes
  it to the output stream in a single `write` call, then calls `flush()`. This
  pushes bytes from the JVM into the operating-system buffer. It does **not**
  call `fsync` on the file descriptor.
- The single write is not atomic on disk: a failure part-way through (for
  example a full disk) can leave a partial last line in the file sink.
- For stdout, `System.out` swallows `IOException`, so after the flush the sink
  checks `PrintStream.checkError()` and fails the batch if a write error was
  recorded. A failed batch is not acknowledged.

Failure and growth behavior:

- **JVM crash or `kill -9` mid-batch.** Any events already written in the
  current batch that have not yet been flushed are lost. Events from prior
  batches that were flushed are held by the OS buffer but may still not be on
  stable storage.
- **Kernel crash or power loss.** Any OS-buffered events are lost, even if the
  JVM flushed them. DBLog never fsyncs.
- **Process restart.** The sink opens the target file with
  `StandardOpenOption.APPEND`. Prior content is preserved, and new events are
  appended on top. A restart after a crash therefore replays any events that
  were not acknowledged at the source, producing duplicate lines for already-
  persisted events. This is the documented at-least-once behavior. Downstream
  consumers are responsible for deduplication if needed.
- **Long-running processes.** The file grows without bound. There is no
  rotation, size cap, or retention policy. Operators should pipe through
  `logrotate` externally or point the sink at a path they rotate.
- **Disk full.** Writes begin to throw `IOException`, which propagates as a
  runtime failure and the batch is not acknowledged. There is no back-pressure
  to the source. The bytes written before the failure stay in the file, which
  can end in a partial line; a restart appends after it without repairing it,
  so readers must tolerate (or an operator must trim) a truncated line.

The NDJSON sink also does not provide:

- atomic file replacement (no write-to-temp + rename on success),
- idempotency (replays after recovery produce duplicate lines on any observer
  who reads the file),
- ordering guarantees across sink restarts (events from the replay window
  overlap with events from before the crash),
- schema-change tracking in the output header.

For production workloads use the JDBC apply sink (see §4.3), which provides
idempotent upsert semantics, or the typed H2 inspection sink (see §4.2) for
structured local inspection with proper relational semantics.

### 4.2 Typed H2 sink

Enable the strict typed H2 inspection sink:

```properties
dblog.sink.typed-h2.path=/path/to/typed-events
```

### 4.3 JDBC target apply

Enable JDBC target apply:

```properties
dblog.target.enabled=true
dblog.target.dialect=POSTGRES|MYSQL
dblog.target.jdbc-url=jdbc:...
dblog.target.username=...
dblog.target.password=...
dblog.target.maximum-pool-size=4
```

Optional target tuning:

- `dblog.target.connection-timeout`
- `dblog.target.retry-backoff`
- `dblog.target.table-mappings[]`

#### 4.3.1 Supported targets

Supported target dialects:

- PostgreSQL
- MySQL

DBLog does **not** support arbitrary JDBC databases.

Every target session is pinned to UTC when the pool opens it: MySQL targets run
`SET SESSION time_zone = '+00:00'`, PostgreSQL targets run
`SET TIME ZONE 'UTC'`. A temporal value bound into a column of the other
zone-awareness (an `Instant` into PostgreSQL `timestamp`, a `LocalDateTime`
into `timestamptz` or MySQL `TIMESTAMP`) is therefore converted in UTC, not in
the JVM's default time zone.

#### 4.3.2 Target table contract and foreign-key constraints

- target tables must already exist,
- target table names/namespaces must match incoming event identity unless
  explicit table mappings are configured,
- target apply supports single-column and composite primary keys,
- the sink uses the ordered primary-key columns from DBLog's neutral model,
- unique constraints or unique indexes beyond the primary key are not
  supported. Upserts resolve conflicts on the primary key only, and replay
  after a restart, or the per-row apply of one source transaction, can pass
  through a state that collides on a secondary unique key. On PostgreSQL
  (`ON CONFLICT (<primary key>)`) the unique violation stops the runtime as a
  hard target failure; on MySQL `ON DUPLICATE KEY UPDATE` fires on any unique
  key and can update the colliding row instead,
- on MySQL targets, `Instant` values (for example from a PostgreSQL
  `timestamptz` column) before 1582-10-15 are not supported: they are bound
  through `setTimestamp` with a Gregorian/Julian calendar and shift by days.

**Foreign-key constraints on the target database during incremental dumps.**
DBLog schedules `ALL_TABLES` chunks in the table order listed in
`dblog.source.tables[]` while simultaneously streaming live CDC events across
all captured tables (including per-transaction `LOG` writes that arrive inside
open dump windows). If the target database enforces active `FOREIGN KEY`
constraints between captured tables, a live `INSERT` or `UPDATE` on a child
table can reach the target before the referenced parent row's dump chunk has
been selected and applied. PostgreSQL reports SQLState `23503`
(`foreign_key_violation`) and MySQL reports error `1452`
(`ER_NO_REFERENCED_ROW_2`, SQLState `23000`). `JdbcApplyChangeEventSink`
classifies target integrity-constraint violations as non-retryable target
contract failures (`FAIL_HARD_CONTRACT_BREACH`) and stops the runtime rather
than silently dropping or reordering events.

To avoid target foreign-key violations during initial `ALL_TABLES` or `TABLE`
backfills, use one of these operational patterns:

1. **Bootstrap without active target foreign keys, then add and validate
   constraints after convergence (recommended).** Create target tables with
   primary keys and indexes first, run the initial `ALL_TABLES` dump to
   `COMPLETED`, and then add `FOREIGN KEY` constraints (`ADD CONSTRAINT ... NOT
   VALID` followed by `VALIDATE CONSTRAINT` on PostgreSQL, or post-load DDL on
   MySQL). Once live steady-state CDC runs after convergence, single source
   transactions that insert parent and child rows in valid order succeed within
   one target JDBC transaction, whereas a later `TABLE` re-dump onto an empty
   parent table while live child CDC flows requires dropping or disabling the
   target FK again during the backfill.
2. **List parent tables before child tables in `dblog.source.tables[]` when
   parent rows are static during backfill.** `ALL_TABLES` dumps tables in
   configured `dblog.source.tables[]` order. Ordering parents before children
   prevents chunk `SELECT` rows on child tables from preceding parent chunks,
   though a concurrent live child `INSERT` referencing a not-yet-dumped parent
   row can still race ahead of the parent scan unless target FKs are disabled
   during bootstrap.
3. **Omit foreign-key constraints on pure analytical or replica read-model
   targets.** Because the upstream OLTP database already enforces referential
   integrity at commit time, downstream read replicas frequently enforce primary
   keys only.

#### 4.3.3 Operation mapping

The target sink maps operations as follows:

- `INSERT` and `UPDATE` become target upsert operations,
- `DELETE` becomes a target delete keyed only by the ordered primary-key values,
- internal watermark/heartbeat events are not target-applied as user-table work.

#### 4.3.4 Upsert and delete semantics

For upsert:

- primary-key columns are always taken from `event.primaryKey`,
- non-primary-key columns come from `event.afterRow`,
- omitted non-primary-key columns are omitted from generated SQL,
- on insert, omitted columns therefore fall back to target defaults / `NULL`,
- on conflict update, omitted columns are left unchanged.

For delete:

- delete uses only the ordered primary-key values,
- deleting an absent target row is treated as a successful no-op.

#### 4.3.5 Batch and transaction boundary

One `appendEvents(List<ChangeEvent>)` call is applied inside one target JDBC
transaction:

- auto-commit is disabled for that apply transaction,
- every applicable event in the batch is translated to target SQL,
- if all statements succeed, the batch is committed once,
- if any statement fails, the whole target batch is rolled back.

#### 4.3.6 Replay and idempotency model

The delivery model is **at-least-once**.

The sink tolerates replay in the shape that DBLog produces:

- unacknowledged source work may be replayed after restart or recovery,
- replay of the same upserted row state converges because apply uses upsert,
- replay of an already-applied delete converges because delete is a no-op when
  the row is absent.

This is **not** a generic claim that arbitrary out-of-order stale event replay
is always safe.

#### 4.3.7 Failure and recovery

If target apply fails before source acknowledgement:

- the target batch is rolled back,
- the source checkpoint is not durably advanced through that failed batch,
- DBLog may replay the same source events later.

Transient target availability failures are retried indefinitely with bounded
per-attempt connection timeout plus configured backoff. Target contract breaches
such as auth failure, privilege failure, or missing target objects fail closed
instead of retrying forever. If a JDBC batch reports both target contract
evidence and later availability-looking follow-on errors, DBLog treats the
batch as a hard target contract failure.

#### 4.3.8 Cross-engine routing (MySQL source ↔ Postgres target)

When source and target engines differ, source `TableId` shapes may not map
directly to target-side schemas. MySQL events carry the database name in the
`schemaName` position (MySQL has no analog of Postgres schemas), so the
default identity resolver sends a MySQL event from database `app` to target
`"app"."<table>"`. This works only if the Postgres target happens to have a
schema literally named after the MySQL database.

For cross-engine flows, configure explicit table mappings:

```properties
# Example: MySQL db=app table=orders → Postgres schema=public table=orders
dblog.target.table-mappings[0].source-schema=app
dblog.target.table-mappings[0].source-table=orders
dblog.target.table-mappings[0].target-schema=public
dblog.target.table-mappings[0].target-table=orders
```

If a source table does not resolve to an existing target table, DBLog fails
closed at preflight with a `missingTargetTable` error. The error message names
the expected target identity and hints at this `dblog.target.table-mappings`
configuration.

#### 4.3.9 Cache growth model

The JDBC-apply sink caches target-table metadata, compiled statement plans,
and prepared-statement factories keyed by source `TableId` and statement
shape. The caches grow with `table_count × distinct_column_shape_count ×
statement_kinds` and do not evict. For typical replication flows (a
fixed set of tables with stable column shapes) the caches stay small. For
sources with many tables or highly heterogeneous column shapes across events,
the caches grow without bound, so operators who anticipate high cardinality
should budget heap accordingly. This implementation does not bound
these caches.

### 4.4 Explicit no-op sink

If you want DBLog to discard emitted events, configure the no-op sink:

```properties
dblog.sink.noop.enabled=true
```

This is the only discard path. If no sink is configured, `runtime` and
`startup-check` fail fast instead of silently dropping data.

## 5. Control plane

### 5.1 Enable the control plane

```properties
dblog.control-plane.enabled=true
dblog.control-plane.host=127.0.0.1
dblog.control-plane.port=8085
```

Use the loopback host for host-run deployments. The packaged Docker example is
the only different bind mechanic in the shipped assets. DBLog listens on
`0.0.0.0` inside the container, and `ops/docker/compose.runtime.yml` publishes
the host port on `127.0.0.1:8085` only so operator access remains local.

For supervisor integration (k8s sidecars, systemd units, integration tests) where
the operator wants the OS to assign a free port, set `dblog.control-plane.port=0`
and point `dblog.control-plane.port-file` at a path the supervisor can read:

```properties
dblog.control-plane.port=0
dblog.control-plane.port-file=/var/run/dblog/port
```

The bound port is written to that file once the HTTP server is up. The write is
atomic (temp file + rename), so a concurrent reader cannot observe a partial
value. The file is removed on graceful shutdown. This pairs naturally with the
single-instance supervisor patterns in §2.5.

A shutting-down process removes the file only if it is still the file that
process wrote. It tells this by the file's identity (inode) and its content. On
file systems that report no file identity, which includes Windows, only the
content is compared, so a file that a newer process rewrote with the same port
number can be removed. Run one instance per port file.

### 5.1.1 Security posture of the control plane

The shipped control plane has **no built-in authentication or authorization.**
It assumes local host access:

- The default bind is `127.0.0.1`, which scopes reachability to the host.
- The packaged Docker compose publishes `127.0.0.1:8085` on the host only.
- The `Host` header is checked against DNS rebinding. A loopback listener
  accepts only loopback names and addresses. With
  `dblog.control-plane.allow-non-loopback=true` the listener also accepts IP
  literals (IPv4 or bracketed IPv6) and the names listed in
  `dblog.control-plane.allowed-hosts`; every other DNS name gets `403`. Add a
  name there when a legitimate caller uses one, for example a compose service
  name (`http://dblog:8085`) or the public name behind a reverse proxy:

  ```properties
  dblog.control-plane.allowed-hosts=dblog,dblog.example.internal
  ```
- Anyone with host access (local shells, co-located processes, compromised
  sidecars) can submit dump requests and read all runtime state without a
  credential.

Any deployment that binds beyond loopback is the operator's responsibility to
front with a reverse proxy (e.g. nginx, Caddy, Envoy, a cloud load balancer)
that enforces:

1. TLS termination,
2. authentication (bearer token, mTLS, OIDC, or organizational standard),
3. optional authorization policy per route (e.g. read-only `GET` access for
   monitoring systems, admin access for request mutation endpoints).

The proxy must reach DBLog with a `Host` that passes the check above: either
forward the client's `Host` (nginx `proxy_set_header Host $http_host;`) and list
the public name in `dblog.control-plane.allowed-hosts` (that match ignores the
port), or connect by IP literal. Use `$http_host` rather than `$host`, which
drops the port: on a non-default port such as `8443` the port must reach DBLog
for the `Origin` check.
Browser access through a TLS-terminating proxy works when the proxy forwards
the browser's `Host`: DBLog accepts an `https://` `Origin` whose host equals
the `Host` header's host, on the same port or on the default port `443` when
the forwarded `Host` has no port. Foreign origins stay rejected.

Do **not** expose the control plane directly on an untrusted network. The
runtime writes control-plane state (dump request lifecycle, schema drift
signals) to the local state store, and a malicious caller with unfettered
access can trivially submit arbitrary dump requests or induce a full re-dump
via the primary-key-drift signal path.

If a future release adds in-process auth, it will be opt-in via a property and
the loopback bind will remain the default posture. Until then, the shipped
control plane is designed for local operator tools (`curl` on the same host,
the shipped demo scripts) and nothing further.

Useful optional properties:

- `dblog.control-plane.allowed-hosts` (only with `allow-non-loopback=true`;
  default empty)
- `dblog.control-plane.executor-max-threads`
- `dblog.control-plane.executor-queue-capacity`
- `dblog.control-plane.max-request-body-bytes`

Key endpoints:

- `GET /api/v1/runtime`
- `GET /api/v1/runtime/health`
- `GET /api/v1/runtime/status`
- `GET /api/v1/runtime/schemas`
- `GET /api/v1/runtime/schema-issues`
- `GET /api/v1/requests`
- `POST /api/v1/requests`
- `GET /api/v1/requests/{requestId}`
- `GET /api/v1/metrics`
- `GET /api/v1/events/summary`

Backpressure visibility:

- MySQL reads source-log events through a bounded in-process queue
  and pauses source fetching when that queue is full instead of failing closed or
  dropping events,
- PostgreSQL remains direct-poll rather than prefetch-queue based, so sink
  pressure slows later source reads without an intermediate queue inside DBLog,
- `runtime`, `runtime/status`, and `metrics` expose source flow-control
  state such as queue depth/capacity, whether source fetching is paused, and
  whether the current pressure diagnosis looks like sink unavailability or sink
  slowdown under load.

### 5.1.2 Educational tap

> **Never enable the tap in production.** When a subscriber falls behind,
> TCP backpressure blocks the DBLog pump thread so you can step through
> windows one event at a time. Never enable it outside local teaching runs.

```properties
dblog.tap.enabled=false
# dblog.tap.queue-capacity=65536
# dblog.tap.standby-threshold-ms=1000
# dblog.tap.heartbeat-interval=2s
```

When enabled, the tap mounts `GET /api/v1/tap/stream` (chunked NDJSON,
one subscriber at a time) on the control plane. The TUI reads events
from this endpoint. The underlying TCP flow control is what stalls the
pump when the subscriber can't keep up (step-mode). The tap route is
only reachable when the control plane itself is enabled, so startup fails
when `dblog.tap.enabled=true` and `dblog.control-plane.enabled=false`.

The startup WARN means only that the educational tap is enabled. Actual
tap-induced pump blocking is surfaced separately:

- server logs emit one `DBLog tap queue is full ...` WARN per tap queue
  lifetime when the queue first fills and the pump blocks,
- the tap stream emits `stream.standby` after
  `dblog.tap.standby-threshold-ms`, then `stream.resumed` after the
  HTTP writer catches up,
- tap `stream.heartbeat` events include `queue_depth` and
  `queue_capacity` for the tap queue.

Do not use `/api/v1/runtime/status` `sourceFlowControl.queueDepth` as tap
queue health. That field describes source-log flow control, not the tap
HTTP stream queue.

### 5.2 Request submission requirements

HTTP request submission requires:

- the process to report request submission as available,
- an H2 driver on the runtime path,
- one resolved state path from:
  - `dblog.runtime.state-path`
  - `dblog.scenario.state-path`

Operational response expectations:

- unknown request ids return `404 not_found`,
- `PRIMARY_KEYS` submissions that target a table outside the current persisted
  captured-schema set or fail submission-time schema-aware literal
  canonicalization return `400 bad_request` synchronously without persisting a
  request row,
- `PRIMARY_KEYS` requests that were already persisted and later lose their
  schema or fail typed JDBC binding during runtime execution are marked
  `FAILED` (the DBLog runtime itself continues operating),
- `TABLE` submissions that target a table outside the current captured-schema
  set are accepted (`201`) and marked `FAILED` asynchronously by the runtime
  (the DBLog runtime itself continues operating),
- missing state-path / embedded state-store wiring returns service unavailable.

### 5.3 Lifecycle summary and kill-safe restart

Request lifecycle summary:

- new submissions start as `QUEUED`,
- the runtime transitions work to `ACTIVE`,
- completed work lands in terminal `COMPLETED`,
- work that cannot be completed (schema drift, missing table, unsupported PK
  type) lands in terminal `FAILED`.

The control plane does not ship operator pause / resume / cancel endpoints.
To pause ingest, stop the DBLog process. To resume, start it again. The
embedded state store persists chunk-level progress at batch boundaries, so a
restart resumes `ACTIVE` requests from the last completed chunk without
re-reading from the source. `COMPLETED` and `FAILED` requests are unaffected
by restart. See [CONTROL_PLANE.md §8](CONTROL_PLANE.md#8-pausing-and-resuming-dblog) for the detailed
kill-safety contract.

## 6. Interpret runtime state

### 6.1 Healthy runtime

At a glance:

- `GET /api/v1/runtime/health` should report `UP`
- `GET /api/v1/runtime/status` should normally show healthy source and sink
  components
- recent logs and metrics should continue moving forward

### 6.2 Schema contract and DDL handling

DBLog does not implement online schema evolution as a supported feature. The
runtime treats schema as a selected-column contract:

- startup inspects each captured source table and stores the observed schema,
- the first successful startup stores the contract schema,
- later startups reconcile the live schema against the stored contract,
- dump and repair chunks must keep the same selected-column fingerprint,
- live stream adapters decode by the selected contract where the source protocol
  gives enough metadata,
- when continuity is uncertain, DBLog records a signal and fails closed rather
  than widening the emitted row shape silently.

The selected contract is the set of columns DBLog emits and fingerprints.
Columns outside that surface are ignored, so they do not appear in emitted rows
and do not change the selected-column fingerprint. An extra supported column
added after the contract exists is therefore treated like an ignored column if
DBLog encounters it at a safe inspection boundary.

Startup and restart reconciliation:

| Source shape at startup | Result |
| --- | --- |
| no stored contract | live schema becomes contract |
| extra non-PK column | accepted as ignored |
| selected column removed | fail closed |
| selected type/source/nullability drift | fail closed |
| primary-key shape drift | fail closed |

Live stream behavior differs by adapter because the source protocols expose
different metadata:

| Live condition | MySQL | PostgreSQL |
| --- | --- | --- |
| captured-table `ADD COLUMN` | fail closed | may decode if unselected |
| extra row metadata column | ignored by contract | ignored by contract |
| missing selected column | fail closed | fail closed |
| selected type drift | fail via DDL path | not an OID guard |
| `TRUNCATE` | fail closed | not captured |
| live PK update | fail closed | fail closed |
| key-only old tuple | n/a | fail closed |
| replica identity drift | n/a | fail closed |

Important details for code reviewers and AI agents:

- A PostgreSQL `TRUNCATE` of a captured table is not captured. The publication
  does not publish it, so the runtime keeps running, no delete reaches the
  sinks, and a later dump does not remove the truncated rows from a target. See
  [adapters/postgres.md](adapters/postgres.md#truncate-is-not-captured).
- MySQL `Query` events expose raw SQL plus a default database, not a structured
  target table id. DBLog therefore fails closed on row-state- or
  schema-affecting DDL in a captured database, including additive `ADD COLUMN`.
- The lower MySQL row decoder can ignore extra `TABLE_MAP` columns when no DDL
  query has stopped the stream first, but online MySQL DDL is still unsupported.
- PostgreSQL `pgoutput` relation messages are structured. The live decoder maps
  tuple values by selected column name, so added unselected relation columns can
  be tolerated mechanically.
- PostgreSQL relation messages carry type OIDs, but the live runtime does not use
  those OIDs as a selected-column type-drift detector. Startup/restart schema
  inspection is the supported point that catches selected type/source/nullability
  drift.
- A tolerated adapter mechanism is not a promise that operators can perform
  online schema evolution. Stop DBLog, make the source change, verify startup
  reconciliation, and submit a fresh full dump when the selected contract changed
  or correctness is uncertain.

Useful code and test anchors for review:

- `core/schema/SchemaPolicyEngine.java`
- `runtime/bootstrap/RelationalRuntimeBootstrap.java`
- `adapter/mysql/internal/MySqlBinlogSession.java`
- `adapter/postgres/internal/PostgresTransactionStreamingSession.java`
- `adapter/mysql/internal/MySqlBinlogSessionTests.java`
- `adapter/postgres/internal/PostgresTransactionStreamingSessionTests.java`

`GET /api/v1/runtime/schemas` reports per-table `schemaStatus` values:

| Status | Meaning |
| --- | --- |
| `OK` | no persisted schema signal for that table |
| `SCHEMA_UNCERTAIN` | schema/metadata continuity is suspect |
| `FULL_DUMP_REQUIRED` | operator action and fresh dump required |

`GET /api/v1/runtime/schema-issues` returns the raw signal lists:

- `fullDumpRequiredSignals`
- `schemaUncertaintySignals`

`FULL_DUMP_REQUIRED` wins over `SCHEMA_UNCERTAIN` for the per-table status.

### 6.3 Full-dump-required

If DBLog reports `FULL_DUMP_REQUIRED`:

1. inspect the reported reason
2. fix the underlying source issue if needed
3. submit a fresh `ALL_TABLES` dump when the source is trustworthy again

Invalidation behavior:

- PK-drift / full-dump-required invalidation retires stale queued and active
  dump requests as `FAILED`,
- DBLog does not silently put old `TABLE` / `ALL_TABLES` requests back into the
  queue after that invalidation boundary,
- full-dump-required signals for that invalidation stay keyed under the
  configured runtime `sourceId`,
- operator recovery should use a fresh submitted request rather than resuming a
  retired pre-drift request.

Typical triggers:

- purged upstream history
- unresolved schema continuity after DDL
- primary-key drift that invalidated in-flight progress
- live primary-key update on a captured table
- PostgreSQL key-only or missing old tuple for a captured-table update/delete
- PostgreSQL local checkpoint ahead of the server's current WAL insert position
  at startup, for example after a failover to a standby that was behind

Because the live MySQL binlog path does not parse DDL, MySQL Query events carry
a default database and raw SQL text, so row-state- or schema-affecting DDL in
the captured database can fail closed even when it targets an uncaptured table.
Treat that as a conservative false positive, verify the source and target state,
and use the same fresh full-dump recovery path.

### 6.4 Schema uncertainty

If DBLog reports schema uncertainty without a full-dump-required state:

1. monitor the runtime and logs
2. verify whether the adapter can recover once trustworthy schema evidence
   appears
3. treat repeated or escalating uncertainty as a candidate for a fresh full
   dump

Typical triggers include malformed DBLog metadata rows, unexpected singleton
metadata behavior, or another DBLog run writing heartbeats on the same source
stream after this runtime has confirmed its own heartbeat.

### 6.5 PostgreSQL dumps waiting for commit visibility

On a PostgreSQL primary a committed transaction can reach the logical stream
before new snapshots see it. DBLog therefore runs a dump or repair read only
after every transaction that changed the read's table is visible (those it has
already read from the log and, at the first such read of each runtime instance,
those holding a write lock on the table from `pg_locks`). The mechanism is
described in `docs/adapters/postgres.md` (commit visibility).

When the check does not pass within its polling budget (at most 20 s, and less
with a short `wal_sender_timeout`), the read is skipped and nothing changes.
The request keeps its state and progress, and window calls are retried after
1 s, doubling to 30 s while checks keep failing and resetting after the next
completed window. Streaming continues between attempts.

Expect waits:

- **While a synchronous standby is unavailable.** Commits wait for it and stay
  invisible. DBLog's own watermark and heartbeat writes wait for it too, as
  they always have, so the runtime loop stalls at its next such write.
- **While commits steadily take several seconds to become visible.** Each
  chunk's check starts again at a 1 s budget and doubles, so with a steady 10 s
  delay a chunk takes about 40 s, about 25 s of it with log reading paused.
- **At a runtime's first dump or repair read behind locked transactions.** Long
  write transactions, sessions idle in transaction after writing the table, and
  prepared transactions that wrote it block dumps and repairs of those tables
  until they finish. An orphaned prepared transaction blocks dumps and repairs
  of those tables until it is committed or rolled back, and a request queued
  behind a blocked one waits too.

What to look for:

- WARN lines, each at most once every 30 s, from the PostgreSQL check
  (`dump or repair read deferred: ... pending transactions=N [<id> (pending
  <ms> ms), ...] (consecutive failed checks=K)`) and from the request scheduler
  (`dump and repair reads are waiting for processed source transactions to
  become visible; retrying in <ms> ms requestId=... scope=...`),
- an INFO line when a runtime's capture finds such transactions
  (`PostgreSQL visibility capture found N running transaction(s) holding write
  locks; ...`),
- with metrics enabled (`dblog.observability.metrics-enabled`, on by default),
  meters tagged `adapter=postgres` in the runtime's Micrometer registry
  (`dblog.runtime.source_visibility.check.failures.total`,
  `dblog.runtime.source_visibility.check.duration` including polling, and the
  gauge `dblog.runtime.source_visibility.unconfirmed_transactions`). These are
  not part of the curated `/api/v1/metrics` payload. A deferred window also
  counts in `dblog.runtime.chunking.chunk_read_window.failures.total`.

To find the transactions named in the WARN line, match the low 32 bits of each
id against `backend_xid` in `pg_stat_activity` or `transaction` in
`pg_prepared_xacts` (queries in `docs/adapters/postgres.md`). End or resolve
them, or restore the standby, and dumps and repairs resume on their own.

For slot tracking, pgJDBC's automatic flush is off on the replication
stream, so the slot's `confirmed_flush_lsn` advances only with DBLog's own
acknowledgements, after local state is durable. On an idle source it trails the
server's WAL by up to about one heartbeat interval (`dblog.heartbeat.interval`)
plus the checkpoint flush interval (`dblog.checkpoint.max-interval`) plus the
status interval (`dblog.source.postgres.status-interval`), about 15 s with the
defaults. That small, steady lag is expected.

## 7. Canonical demos and packaged example

Canonical local demos:

- `scripts/demo/mysql_to_ndjson.py`
- `scripts/demo/mysql_to_postgres.py`
- `scripts/demo/postgres_to_mysql.py`

Packaged Docker example:

- `ops/docker/README.md`
- `ops/docker/compose.runtime.yml`
- `ops/docker/examples/mysql-to-postgres/application.properties`

These are the best starting points if you want a real property set instead of
inventing one from scratch. The packaged example still keeps the operator-facing
control plane local by publishing `127.0.0.1:8085` on the host. When you
recreate the fixture databases from scratch, also clear the bind-mounted example
runtime state under `ops/docker/example-state/mysql-to-postgres/` before the
next packaged start so DBLog does not resume from a stale example checkpoint
against a fresh source history.

The canonical demos and local host-run examples enable source reconnect retry
for transient availability failures. Contract and correctness failures, such as
unsupported DDL or incompatible schema changes, still fail closed.
For unsupported live DDL, restart alone is not recovery because the same persisted
state/checkpoint can replay the DDL before a fresh dump can be submitted. When
the state store is available, destructive live DDL, a truncate that reaches
DBLog, selected-column source metadata drift, selected-column row tuple drift,
and live primary-key update paths record a full-dump-required signal before
failing closed. Verify or rebootstrap the target, clear or replace the affected
runtime state files, then restart and submit a fresh `ALL_TABLES` dump.
Remember that `dblog.runtime.state-path` is an H2 file prefix rather than a
directory, so remove `<state-path>.mv.db` and any `<state-path>.trace.db` /
`<state-path>.lock.db` files, or use a new state path.

For the packaged container path, do not stop at `runtime/status`. Use the
packaged proof flow in [ops/docker/README.md](../ops/docker/README.md#packaged-example-deployment).
It seeds MySQL, starts the packaged runtime, submits `ALL_TABLES`, verifies
PostgreSQL convergence, applies a later live MySQL change, and verifies
PostgreSQL converges again.

## 7.1 Success criteria for the canonical examples

Use these as the practical "it is working" signals:

| Example | Startup success | Replication success |
| --- | --- | --- |
| `mysql_to_ndjson.py` | runtime starts and writes logs cleanly | NDJSON file receives live events |
| `mysql_to_postgres.py` | runtime starts and control plane is reachable | initial `ALL_TABLES` dump converges, then later live MySQL changes converge into PostgreSQL |
| `postgres_to_mysql.py` | runtime starts and control plane is reachable | initial `ALL_TABLES` dump converges, then later live PostgreSQL changes converge into MySQL |
| Packaged Docker example | container starts and control plane is reachable on `127.0.0.1:8085` | initial `ALL_TABLES` dump converges, then later live MySQL changes converge into PostgreSQL |

Good general success signals:

- request submission is available when expected,
- queued requests drain,
- no schema-issue escalation appears during normal runs,
- recent logs and metrics continue to move forward,
- source flow-control remains healthy, or if source fetching is paused because a
  bounded queue is full, the operator-facing diagnostics clearly explain whether
  the sink is unavailable or simply slower than the current inbound source
  pressure,
- target-side final row state matches the source-side intended outcome.

## 8. Verification commands

For first-contact validation, start with one local demo or one
`startup-check` run.

Quick live proof (fastest way to see data flowing end-to-end):

```bash
# macOS/Linux
python3 scripts/demo/mysql_to_postgres.py

# Windows (PowerShell / CMD)
py -3 scripts/demo/mysql_to_postgres.py
```

Other canonical demos (see §7):

```bash
# macOS/Linux
python3 scripts/demo/mysql_to_ndjson.py
python3 scripts/demo/postgres_to_mysql.py

# Windows (PowerShell / CMD)
py -3 scripts/demo/mysql_to_ndjson.py
py -3 scripts/demo/postgres_to_mysql.py
```

On macOS/Linux, the demo entrypoints are also executable, so
`./scripts/demo/mysql_to_postgres.py` and its siblings work too.

Short local verification:

`check` is the normal local developer verification task for this repo.

```bash
./gradlew check
```

Unit and in-process integration tests:

```bash
./gradlew test
./gradlew integrationTest
```

CI-style verification (includes the Docker-backed integration and e2e lanes):

```bash
./gradlew check
./gradlew integrationTestDocker
./gradlew e2eTestDocker
```

Cross-version support matrix:

```bash
./gradlew compatibilityMatrix
```

## 9. Common operator failure classes

Practical failure interpretation:

- startup preflight failures usually mean source prerequisites or credentials
  are wrong
- target apply retries usually indicate transient target unavailability
- target apply hard failures usually indicate schema/privilege/contract drift
- missing or malformed metadata tables are treated as contract boundaries, not
  soft warnings
- purged source history is a fail-closed condition rather than an automatic
  resnapshot path

## 9.1 Operational hazards specific to this implementation

### 9.1.1 Upgrading the DBLog binary against an existing local state store

The local H2 state store does not carry a schema version and does not run a
general migration engine. Startup performs one narrow in-place column widening
when opening an older store, widening `TABLE_SCHEMA_CURRENT.PRIMARY_KEY_COLUMN`
and `TABLE_SCHEMA_OBSERVED.PRIMARY_KEY_COLUMN` to `VARCHAR(4096)` so longer
composite primary-key descriptors fit without losing existing checkpoints or
request history.

Other incompatible upgrades still require resetting or rebuilding local files.
That includes state-store table or column changes that have no in-place step,
and `typed-h2` inspection-mirror upgrades across mirror table naming changes
where an existing legacy mirror table cannot be migrated automatically. When
upgrading across those changes, reset the local state files for
`dblog.runtime.state-path` before starting the new binary by removing
`<state-path>.mv.db` and any `<state-path>.trace.db` / `<state-path>.lock.db`
files (and the `typed-h2` mirror file when applicable), or point at a fresh
path, then re-submit any required dump requests. For a production deployment,
run a versioned migration outside DBLog.

#### Upgrading from builds before 8036f38

Builds from commit `8036f38` onward change four behaviors that an existing
deployment notices on its first start after the upgrade:

- **PostgreSQL slot and publication names.** When
  `dblog.source.postgres.slot-name` or `dblog.source.postgres.publication-name`
  is unset, DBLog derives `slot_<id>` and `pub_<id>` from
  `dblog.source.id`. Older builds lower-cased the id, replaced every character
  outside `[a-z0-9_]` with `_` and cut the result at 63 characters (`orders-db`
  gave `slot_orders_db`). Current builds keep that form only when the id
  matches `[A-Za-z0-9_]+` and the prefixed name fits in 63 characters;
  otherwise they append `_` and a 10-hex SHA-256 suffix of the id. An affected
  DBLog-managed deployment creates a new slot after the upgrade; startup then
  finds the stored checkpoint behind that slot, records a full-dump-required
  signal and refuses to start, and the old slot keeps retaining WAL. Before
  upgrading, pin both properties to the existing names (see
  `pg_replication_slots` and `pg_publication`), or drop the old slot and
  bootstrap again with a fresh state store.
- **Typed H2 inspection sink.** Mirror table names now always end in a
  12-hex hash suffix (`MIRROR_<stem>_<hash>`), so mirror tables created by
  older builds are not reused. Reset the `dblog.sink.typed-h2.path` files as
  described above.
- **MySQL schema fingerprints.** The stored contract fingerprint changes for
  these column types, so affected tables fail closed at startup with
  "full dump required because schema continuity is uncertain" (§6.2, §6.3):
  - `ENUM(...)` and `SET(...)` with an upper-case letter in a member label:
    the source type now keeps the declared label case (older builds
    lower-cased it),
  - `TINYINT(1) UNSIGNED` and `TINYINT(1) ZEROFILL`: now `INTEGER` (older builds
    mapped them to `BOOLEAN`),
  - `TINYINT(n)` and `BIT(n)` whose width starts with `1` but is not `1`, such
    as `TINYINT(10)` or `BIT(16)`: now `INTEGER` and `BINARY` (older builds
    mapped them to `BOOLEAN`).
- **Window timeouts.** A dump or repair request now fails after
  `dblog.runtime.max-consecutive-window-timeouts` consecutive window timeouts
  (default `5`); older builds kept waiting. See §2.4.3.

### 9.1.2 Source credentials in configuration

Source passwords (`dblog.source.mysql.password`, `dblog.source.postgres.password`,
`dblog.target.password`) are plain string properties bound by Spring's
`@ConfigurationProperties`. DBLog does **not** wrap them in a redacting
secret-value type. Two practical consequences:

- Do not enable DEBUG-level logging on Spring's property-binding packages
  (`org.springframework.boot.context.properties.bind`, `org.springframework.core.env`).
  At DEBUG, Spring may log bound property values including passwords. The
  default log level does not print them.
- The embedded Spring Boot actuator is on the classpath but is not reachable
  over HTTP in the default configuration (`spring.main.web-application-type=none`).
  If you ever enable a web application type or expose the actuator separately,
  configure `management.endpoint.env.keys-to-sanitize` to redact password
  properties.

Heap/thread dumps will contain the password strings in plaintext regardless.
For deployments that carry real secrets, consider injecting credentials from
an external secrets store rather than pinning them in
`application.properties`.

## 10. Troubleshooting

Use this table as the first-pass operator guide.

| Symptom | Likely cause | Where to look | Operator action |
| --- | --- | --- | --- |
| Startup fails before runtime begins | bad credentials, missing table, invalid source prerequisite, or selected-column schema drift against a stored contract | startup logs, implementation spec for the adapter, persisted schema issues if a state store was available | fix source config or source DB state. For contract drift, submit a fresh `ALL_TABLES` dump after the source is trustworthy |
| Control plane is enabled but request submission is unavailable | no active request-processing runtime or unresolved state path | `GET /api/v1/runtime`, request submission message | ensure the process is in the right boot mode and a valid runtime/scenario state path is configured |
| `runtime/health` is `DOWN` | runtime fail-closed boundary hit | `GET /api/v1/runtime/health`, recent logs | inspect the failure class/message, fix the underlying contract problem, then restart or rerun |
| `schemaStatus=FULL_DUMP_REQUIRED` | purged history, unresolved schema continuity, or primary-key drift | `GET /api/v1/runtime/schemas`, `GET /api/v1/runtime/schema-issues`, logs | fix the underlying issue, then submit a fresh `ALL_TABLES` dump |
| `schemaStatus=SCHEMA_UNCERTAIN` persists too long | adapter cannot obtain trustworthy schema or metadata evidence | `runtime/schemas`, `runtime/schema-issues`, recent logs | monitor first. If it does not clear, treat it as a candidate for a fresh full dump |
| Target apply keeps retrying | transient target outage or target DB not yet reachable | `runtime/status`, recent logs | restore target availability and wait for retry convergence |
| Target apply fails hard instead of retrying | target contract breach such as missing schema/table/column or PK mismatch | recent logs, target apply spec | align target schema/privileges/PK contract, then restart or retry |
| No requests drain after submission | runtime not processing requests or state-path mismatch | `GET /api/v1/requests`, `runtime/status` | confirm request submission path and active runtime state |
| PostgreSQL dump or repair stays `ACTIVE` without progress, WARN `dump or repair read deferred` | transactions that changed the dumped table are not yet visible because a synchronous standby is down or transactions holding a write lock on the table at the runtime's first dump read (sessions idle in transaction after writing it, prepared transactions) have not ended (a request queued behind a blocked one also waits) | recent logs, `pg_stat_activity`, `pg_prepared_xacts`, §6.5 | restore the standby or end/resolve the named transactions, and the request resumes on its own |
| Dump or repair request transitions to `FAILED` after repeated watermark-window timeouts | `dblog_meta.watermarks` is missing from a `USER_MANAGED` PostgreSQL publication or MySQL binlog filter (`lowWatermarkReceived=false`), or heavy replication lag / long source transactions prevented `HIGH` from arriving within `dblog.runtime.max-window-duration` (`lowWatermarkReceived=true`) | `GET /api/v1/requests/{requestId}`, recent WARN logs, §2.4.3 | if `lowWatermarkReceived=false`, verify `dblog_meta.watermarks` is replicated (`ALTER PUBLICATION ... ADD TABLE dblog_meta.watermarks` or MySQL binlog filter) and resubmit. If `lowWatermarkReceived=true`, let backlog drain or raise `dblog.runtime.max-window-duration` and resubmit |
| Demo starts but no convergence happens | source not changing, dump not submitted, or target not aligned | demo log, control plane, target DB query | submit the expected request and verify target schema plus runtime health |

When in doubt:

1. check `runtime/health`
2. check `runtime/status`
3. check `runtime/schema-issues`
4. inspect recent logs
5. trigger a fresh `ALL_TABLES` dump only after the underlying source/target
   contract is healthy again
