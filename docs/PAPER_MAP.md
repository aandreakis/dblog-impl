# Paper-to-code map

This file is an audit/navigation artifact for readers verifying that this
repository implements the DBLog paper's Algorithm 1. It maps each step of the
algorithm to the code that realizes it, the fail-closed guard that enforces
it, and the test that locks it.

**This file is not a spec.** Semantic guarantees and fail-closed boundaries
live in [README.md](../README.md), the Javadocs on the key source types under
[`src/main/java`](../src/main/java), and the adapter/operator docs. This file
is the audit/index layer, not the authoritative contract.

## How to read the table

- **Primary key is the 10-step procedural breakdown in the table below.**
  Each row maps one algorithm step to the code, guardrail, and tests that
  currently realize it.
- **"Paper Alg 1" column** cites the paper's own tighter numbering, verified
  against the paper. Steps (1) and (3) additionally carry inline
  `paper Algorithm 1 step N` citations in the code. The remaining numbered
  steps are documented here but not anchored inline.
- **Prefer symbol anchors over bare line anchors.** Exact line ranges are
  included only where they help audit the reconciler state machine. Reconciler
  edits or method extractions will shift them (see
  [Maintenance norm](#maintenance-norm) below).

## Step ↔ code map

| §3 step | Paper Alg 1 | Code anchor | Fail-closed guard | Test lock |
|---|---|---|---|---|
| 1. pause forwarding | step (1) | Single loop thread: `runtime/loop/RuntimeRequestPump#runUntilStopped` either streams transactions or runs a window call, never both (single-consumer contract on `adapter/api/SourceRuntime#readPendingTransaction`). PostgreSQL: the loop thread polls the replication stream directly (`PostgresLiveStreamingRuntime#readPendingTransaction`, flow-control mode `DIRECT_POLL`), so it stops reading while the window call runs. MySQL: the binlog thread fills `runtime/sql/BoundedSourceEventQueue` and the loop thread stops draining it | MySQL: `IllegalStateException` from `BoundedSourceEventQueue#pollNow` / `assertSingleConsumer` when `-Ddblog.assertions=true` | `runtime/sql/BoundedSourceEventQueueTests`, `e2e/LiveMode*AllTablesConvergenceTests` |
| 2. generate LW/HW tokens | (setup, not numbered in paper) | `core/model/WatermarkToken#random` (UUID-backed). Allocation sites: `PostgresLiveStreamingRuntime#executeChunkReadInWatermarkWindow`, `MySqlLiveStreamingRuntime#executeChunkReadInWatermarkWindow`, `MySqlBufferedStreamingRuntime#executeChunkReadInWatermarkWindow`, `InspectionOnlySourceRuntime#executeChunkReadInWatermarkWindow`. Port: `adapter/api/WatermarkWindowRuntime#executeChunkReadInWatermarkWindow` | Blank token → `IllegalArgumentException` in `WatermarkToken` constructor | Exercised by every watermark-window test |
| 3. write LW | step (2) | Runtime `executeChunkReadInWatermarkWindow` implementations write `window.low()` via `WatermarkMetadataWriter#writeWatermark`. Concrete writers: `JdbcPostgresWatermarkTableHelper#writeWatermark`, `JdbcMySqlWatermarkTableHelper#writeWatermark`. PostgreSQL with tracked transactions: `JdbcPostgresWatermarkTableHelper#writeWatermarkReturningSnapshot` returns the UPDATE's snapshot for the visibility check | `WatermarkSequenceException` in `WindowReconciler.ReconciliationSession#apply` at `WindowReconciler.java:301-315` (duplicate LW, LW-after-HW) and `WindowReconciler.java:316-321` (HW without LW) | `e2e/InspectionMode{MySql,Postgres}MetadataContaminationTests` |
| 4. SELECT chunk | step (3) | `DefaultDumpWindowCoordinator#coordinateNextTableChunk` and `DefaultTargetedRepairCoordinator#coordinate` comments cite "Algorithm 1 step 3". Port: `adapter/api/SourceChunkReader`. PostgreSQL: the read runs only after `PostgresVisibilityGuard#awaitVisible` passes (see the commit-visibility delta below) | Unsupported-PK rejection at orchestration time, schema-fingerprint drift → `FullDumpRequiredSignal`. PostgreSQL: `SourceVisibilityPendingException` refuses the read; the request is retried later | `e2e/InspectionMode{MySql,Postgres}DumpFlowTests`, `e2e/InspectionMode*SchemaDriftInvalidationTests`, `adapter/postgres/internal/PostgresLiveStreamingRuntimeVisibilityTests` |
| 5. write HW | step (4) | Same runtime `executeChunkReadInWatermarkWindow` implementations as step 3, with `window.high()`. PostgreSQL writes it only after an accepted read | `WatermarkSequenceException` in `WindowReconciler.ReconciliationSession#apply` at `WindowReconciler.java:316-334` (HW-before-LW, duplicate HW) | `e2e/InspectionMode{MySql,Postgres}MetadataContaminationTests` |
| 6. resume log processing | step (5) | Implicit: `RuntimeRequestPump#runUntilStopped` returns from the reconciliation branch to the sink branch. No explicit "resume" call | Same single-consumer invariant as step 1 | Same as step 1 |
| 7. forward log events normally | (reconciliation loop) | `WindowReconciler.ReconciliationSession#apply` batch loop at `WindowReconciler.java:249-267`. Every non-watermark event is emitted as-is: before the HW at `WindowReconciler.java:353-363` (after a possible collision removal), after the HW at `WindowReconciler.java:348-351` | Unexpected watermark token → `WatermarkSequenceException` at `WindowReconciler.java:343-345`, metadata-table non-WATERMARK event → `WindowReconciler.java:291-296` | `WindowReconcilerTests#preservesOrderedEmissionWithoutTimeTravel`, live convergence e2e |
| 8. begin tracking collisions at the pause position | (reconciliation loop) | Collision tracking starts when the coordinator opens the session, right after the window call and before any further log read (`DefaultDumpWindowCoordinator#openWindow`, `DefaultTargetedRepairCoordinator#openWindow`), not when the LW is observed. Observing the LW at `WindowReconciler.java:301-315` sets `lowSeen` for the sequence checks only and is not forwarded downstream | Duplicate LW, or LW-after-HW, throws | `WindowReconcilerTests` ordering cases, `WindowReconcilerTests#eventsBeforeTheLowWatermarkCollideButOnlyForTheSameTableAndKey`, `WindowReconcilerCommitVisibilityGapTests` |
| 9. non-watermark event before HW: forward + maybe remove PK | (reconciliation loop) | `WindowReconciler.java:353-363` (PK collision removal + emit), for events before and after the LW alike | Metadata-table non-WATERMARK event rejected at `WindowReconciler.java:291-296` | `WindowReconcilerTests#removesSnapshotRowsThatCollideWithinWindow`, `WindowReconcilerCommitVisibilityGapTests`, `e2e/LiveMode*Convergence*` |
| 10. at HW: emit remaining, complete chunk | (reconciliation loop) | `WindowReconciler.java:316-334` (HW detect) + `WindowReconciler.java:131-150` (`emitRemainingSelectedRows`), `chunkCompleted()` accessor at `WindowReconciler.java:269-271` | HW-before-LW, duplicate HW, throws | `WindowReconcilerTests`, `e2e/LiveMode*AllTablesConvergenceTests` |
| Cross-cut: checkpoint-after-local-state ordering | none | `DefaultDumpWindowCoordinator#acknowledgeCompletedBatch` persists `completeChunk` before `runtime.acknowledge`. `openWindow` opens a `WindowReconciler.ReconciliationSession` and `readUntilChunkComplete` waits for `chunkCompleted()` | `chunkCompleted()` gate enforced by caller | `e2e/InspectionMode*RestartRecoveryTests`, `e2e/InspectionMode*TargetedRepairRecoveryTests` |
| Cross-cut: restart + stale-token drainage | none | `state/h2/H2RuntimeStateStore.java` checkpoint reload, `runtime/host/DbLogRuntimeHostLifecycle.java` resume path. Stale-run-id tokens drained silently at `WindowReconciler.java:335-342` | Schema fingerprint mismatch on resume → `FullDumpRequiredSignal`, blank run id still fails closed | `e2e/InspectionMode{MySql,Postgres}RestartRecoveryTests` |
| Cross-cut: runtime reopened during an open window | none | `requireWindowRun` in `DefaultDumpWindowCoordinator` and `DefaultTargetedRepairCoordinator`, checked before each log read: a run-id change after the window call returned fails the window as retryable, because the reopened runtime restarts the log from the last checkpoint and the window's HW would never arrive. A read that reopens the runtime returns an empty poll (`RetryingWatermarkWindowRuntime`), so the window never consumes a transaction of the reopened runtime | Retryable `CoreRequestExecutionException` (retried by `runUntilStopped`, propagated by `processPendingRequests`); dump progress restarts from the last completed boundary, a repair reruns; the reopened runtime replays what the abandoned window had applied | `core/request/DefaultDumpWindowCoordinatorTests`, `core/request/DefaultTargetedRepairCoordinatorTests`, `runtime/host/RetryingWatermarkWindowRuntimeTests` |

## Existing inline citations

Five inline `paper Algorithm 1 step N` citations exist in the repository
today. When a new citation is added to code or docs, extend the matching row
above and add the file to this list:

- `runtime/sql/BoundedSourceEventQueue.java:25`: step 1
- `adapter/api/SourceRuntime.java:16`: step 1
- `adapter/api/SourceChunkReader.java:15`: step 3
- `core/request/DefaultDumpWindowCoordinator.java:108`: step 3
- `core/request/DefaultTargetedRepairCoordinator.java:95`: step 3

## Maintenance norm

- When a `paper Algorithm 1 step N` citation is added or removed in code
  or docs, update the corresponding row above and the list of existing
  citations.
- When a reconciler line range shifts (method extraction, reformat), resync
  the remaining exact `WindowReconciler.java:*` cells or replace them with a
  stable method anchor if the precise range no longer helps auditability.
- Rows are drift-guarded by the tests in the rightmost column. If a cited
  test class stops existing, update or remove the row: do not leave a dead
  entry.

## Paper-vs-implementation deltas

The step map above covers **conformance** to Algorithm 1. This section covers
the other axis: places where the repository realizes the paper differently,
adds a mechanism to keep a paper guarantee on a source that breaks one of its
assumptions, modernizes it, or deliberately omits a feature the paper
mentions. Each row points at the authoritative prose. The source of truth lives there, not here.

### Realized differently, same guarantee

| Paper concept | Realization here | Source |
|---|---|---|
| Step (1) "pause log event processing" | Neither adapter pauses the replication connection itself; the single loop thread stops reading the log while a window call runs. PostgreSQL: the loop thread polls pgJDBC's replication stream directly, with no queue inside DBLog, so unread messages wait in the connection's buffers and TCP back-pressure reaches the server. MySQL: the binlog thread keeps reading events into `BoundedSourceEventQueue`; the loop thread stops draining it, and the binlog thread blocks when the queue is full. | [SourceRuntime.java](../src/main/java/io/github/aandreakis/dblog/adapter/api/SourceRuntime.java), [PostgresLiveStreamingRuntime.java](../src/main/java/io/github/aandreakis/dblog/adapter/postgres/PostgresLiveStreamingRuntime.java), [BoundedSourceEventQueue.java](../src/main/java/io/github/aandreakis/dblog/runtime/sql/BoundedSourceEventQueue.java) |
| Window from the low to the high watermark: log events between the two watermarks remove colliding chunk rows | The window starts at the pause position, the log position where reading paused for the window call. Every non-watermark event read after it and before the HW removes a colliding chunk row, including events read before the LW event; the LW only checks the watermark sequence. The precondition, a session sees only events read after its window call started, is structural: each coordinator's `openWindow` runs the window call and opens the session with no log read in between. On a PostgreSQL primary a transaction can be in the log before the LW yet invisible to the read; its event is then still inside the window. The rule is source-neutral, so MySQL windows use it too. | [WindowReconciler.java](../src/main/java/io/github/aandreakis/dblog/core/reconcile/WindowReconciler.java) class Javadoc, Generalized DBLog ([arXiv:2609.08160](https://arxiv.org/abs/2609.08160)) Section 7.3 |
| §3.1 "we assume an LSN encoded as an 8-byte monotonically increasing number" | `ChangeEvent.sourcePosition` is an opaque `SourcePosition` interface typed per adapter (`PostgresLsn`, `MySqlSourcePosition`), not a `long`. Algorithm 1 needs only monotonicity + comparability within a source, which each typed record upholds via its own `Comparable` implementation. A uniform `long` cannot losslessly cover every vendor (SQL Server's 10-byte LSN, Oracle SCNs > 2^63). Debezium's connectors diverge per-source for the same reason. | [SourcePosition.java](../src/main/java/io/github/aandreakis/dblog/core/model/SourcePosition.java), [PostgresLsn.java](../src/main/java/io/github/aandreakis/dblog/adapter/postgres/PostgresLsn.java), [MySqlSourcePosition.java](../src/main/java/io/github/aandreakis/dblog/adapter/mysql/MySqlSourcePosition.java) |

### Added to keep the guarantee

| Paper assumption | Added here | Why | Source |
|---|---|---|---|
| A chunk read that starts after the low watermark write sees every transaction logged before it (W6, "visibility order", in Generalized DBLog Section 7.3) | PostgreSQL commit-visibility check. The runtime tracks every transaction it read from the log with a row change, with the tables of those changes, and at each runtime instance's first dump or repair read also every running transaction that holds a write lock on a captured table (`pg_locks`). A dump or repair read of a table runs only after a snapshot taken after the pause shows finished all of them that changed that table (the window matches events by table and key); the HW is written only after such a read. A failed check refuses the read, and the request is retried later while streaming continues. MySQL relies on `binlog_order_commits = ON`, the default, and adds no check. | A PostgreSQL primary does not guarantee W6: a transaction reaches the logical stream once its commit record is flushed, and new snapshots see it only after it leaves the ProcArray. This is the third way of Generalized DBLog ([arXiv:2609.08160](https://arxiv.org/abs/2609.08160)), Section 7.3, for a capture that pauses log processing: window-discard from the pause position, a read accepted only if every transaction before that position is in its snapshot, the HW written only after an accepted read, and a separate check for earlier transactions (the capture). | [adapters/postgres.md](adapters/postgres.md#commit-visibility), [PostgresVisibilityGuard.java](../src/main/java/io/github/aandreakis/dblog/adapter/postgres/internal/PostgresVisibilityGuard.java), [adapters/mysql.md](adapters/mysql.md) |

### Modernizations

| Paper choice | Choice here | Why | Source |
|---|---|---|---|
| PostgreSQL logical decoding via `wal2json` (paper, 2019) | `pgoutput` (PostgreSQL 10+ standard) | Ships with every supported PG release (14-18), with no external shared library or install step. Standard PostgreSQL logical-replication output plugin with binary protocol decoded directly by pgJDBC. Equivalent for the algorithm: both deliver committed transactions in the order of their commit records. Neither makes that order the order in which commits become visible on a primary, which the commit-visibility row above handles. | [adapters/postgres.md](adapters/postgres.md#why-pgoutput-rather-than-wal2json) |

### Deliberately omitted

| Paper calls for | Shipped here | Compensating lever | Source |
|---|---|---|---|
| Active/passive HA coordinated by Zookeeper | Single-process runtime. `SourceOwnershipRepository` records a single-owner `sourceId`, and the default H2 state store holds an exclusive file lock. No leases, fence tokens, or automated takeover. | External single-instance supervisor: Kubernetes `replicas: 1`, systemd `Restart=always`, Nomad single-count, Docker Swarm / ECS single-replica. Optional lease-elector sidecar for hot failover. | [README.md](../README.md), [OPERATION.md §2.5](OPERATION.md#25-deployment-posture-and-high-availability) |
| Chunk-SELECT throttling for large-table dumps against hot sources | No runtime rate limiter. No `chunksPerSecond`, no `rowsPerSecond`, no adaptive source-feedback throttling. | `chunkSize` tuning plus stop/start the DBLog process. Chunk-level progress is persisted at batch boundaries, so restart resumes from the last completed chunk without source-side re-reading. See [CONTROL_PLANE.md §8](CONTROL_PLANE.md#8-pausing-and-resuming-dblog). | [README.md](../README.md), [OPERATION.md §2.4.1](OPERATION.md#241-throttling-dump-chunk-reads) |
| Exactly-once delivery | At-least-once against durable sinks. | JDBC sink is idempotent via primary-key upsert, so duplicates are absorbed at the cost of redundant writes. NDJSON sink is not idempotent: downstream consumers must handle deduplication. | [JdbcApplyChangeEventSink.java](../src/main/java/io/github/aandreakis/dblog/sink/jdbc/JdbcApplyChangeEventSink.java), [NdjsonChangeEventSink.java](../src/main/java/io/github/aandreakis/dblog/sink/ndjson/NdjsonChangeEventSink.java), [OPERATION.md §4.3.6](OPERATION.md#436-replay-and-idempotency-model) |
| Durable DDL history / schema replay across offline periods | Fail-closed. Non-additive schema changes that occur while DBLog is offline fail startup when detected during contract bootstrap, or produce `FullDumpRequiredSignal` on the next affected request. | Operator triggers a fresh dump for affected tables. No schema-history topic. | [README.md](../README.md), [adapters/mysql.md](adapters/mysql.md), [adapters/postgres.md](adapters/postgres.md) |

When code changes touch a behaviour indexed above, update the authoritative
source comment/Javadoc or linked operator/adapter document first. The one-line
summary here can then be resynced if the delta shifts.
