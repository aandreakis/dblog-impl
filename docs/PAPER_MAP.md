# Paper-to-code map

This table maps each step of Algorithm 1 from the DBLog paper to its
implementing class, safety check, and tests. Semantic guarantees and fail-closed
rules live in [README.md](../README.md), the Javadocs under
[`src/main/java`](../src/main/java), and the adapter and operator docs rather
than here.

## How to read the table

- **Primary key is the 10-step procedural breakdown below.** Each row maps one
  algorithm step to the code, guardrail, and tests that implement it.
- **Paper Alg 1 column** cites the paper's own tighter numbering, verified
  against the paper. Steps (1) and (3) also carry inline
  `paper Algorithm 1 step N` citations in the code, while the remaining
  numbered steps are documented here without inline comments.
- **Symbol anchors take priority over line numbers.** Exact line ranges appear
  only where they help audit the reconciler state machine, because edits or
  method extractions shift them (see [Maintenance norm](#maintenance-norm)).

## Step ↔ code map

| §3 step | Paper Alg 1 | Code anchor | Fail-closed guard | Tests |
|---|---|---|---|---|
| 1. pause forwarding | step (1) | Single loop thread (`runtime/loop/RuntimeRequestPump#runUntilStopped`) either streams transactions or runs a window call, never both (single-consumer contract on `adapter/api/SourceRuntime#readPendingTransaction`). On PostgreSQL, the loop thread polls the replication stream directly (`PostgresLiveStreamingRuntime#readPendingTransaction`, flow-control mode `DIRECT_POLL`), so it stops reading while the window call runs. On MySQL, the binlog thread fills `runtime/sql/BoundedSourceEventQueue` and the loop thread stops draining it | On MySQL, `IllegalStateException` from `BoundedSourceEventQueue#pollNow` / `assertSingleConsumer` when `-Ddblog.assertions=true` | `runtime/sql/BoundedSourceEventQueueTests`, `e2e/LiveMode*AllTablesConvergenceTests` |
| 2. generate LW/HW tokens | (setup, not numbered in paper) | `core/model/WatermarkToken#random` (UUID-backed) via port `adapter/api/WatermarkWindowRuntime#executeChunkReadInWatermarkWindow`, allocated in `PostgresLiveStreamingRuntime#executeChunkReadInWatermarkWindow`, `MySqlLiveStreamingRuntime#executeChunkReadInWatermarkWindow`, `MySqlBufferedStreamingRuntime#executeChunkReadInWatermarkWindow`, and `InspectionOnlySourceRuntime#executeChunkReadInWatermarkWindow` | Blank token throws `IllegalArgumentException` in `WatermarkToken` constructor | Exercised by every watermark-window test |
| 3. write LW | step (2) | Runtime `executeChunkReadInWatermarkWindow` implementations write `window.low()` via `WatermarkMetadataWriter#writeWatermark` (`JdbcPostgresWatermarkTableHelper#writeWatermark`, `JdbcMySqlWatermarkTableHelper#writeWatermark`). On PostgreSQL with tracked transactions, `JdbcPostgresWatermarkTableHelper#writeWatermarkReturningSnapshot` returns the UPDATE snapshot for the visibility check | `WatermarkSequenceException` in `WindowReconciler.ReconciliationSession#applyInto` at `WindowReconciler.java:352-366` (duplicate LW, LW-after-HW) and `WindowReconciler.java:367-372` (HW without LW) | `e2e/InspectionMode{MySql,Postgres}MetadataContaminationTests` |
| 4. SELECT chunk | step (3) | `DefaultDumpWindowCoordinator#coordinateNextTableChunk` and `DefaultTargetedRepairCoordinator#coordinate` comments cite "Algorithm 1 step 3" using port `adapter/api/SourceChunkReader`. On PostgreSQL, the read runs only after `PostgresVisibilityGuard#awaitVisible` passes (see the commit-visibility delta below) | Unsupported-PK rejection at orchestration time, and schema-fingerprint drift throws `FullDumpRequiredSignal`. On PostgreSQL, `SourceVisibilityPendingException` refuses the read and the request is retried later | `e2e/InspectionMode{MySql,Postgres}DumpFlowTests`, `e2e/InspectionMode*SchemaDriftInvalidationTests`, `adapter/postgres/internal/PostgresLiveStreamingRuntimeVisibilityTests` |
| 5. write HW | step (4) | Same runtime `executeChunkReadInWatermarkWindow` implementations as step 3, with `window.high()`. PostgreSQL writes it only after an accepted read | `WatermarkSequenceException` in `WindowReconciler.ReconciliationSession#applyInto` at `WindowReconciler.java:367-385` (HW-before-LW, duplicate HW) | `e2e/InspectionMode{MySql,Postgres}MetadataContaminationTests` |
| 6. resume log processing | step (5) | `WindowTransactionWaiter#reconcileUntilHigh` resumes polling `WatermarkWindowRuntime#readPendingTransaction` inside dump and repair coordination right after `openWindow` returns, streaming pre-HW log transactions until `HIGH` completes before control returns to `RuntimeRequestPump#runUntilStopped` | Same single-consumer invariant as step 1, plus `WindowTransactionWaiter#requireWindowRun` run-id guard | `WindowTransactionWaiterTests`, `e2e/LiveMode*AllTablesConvergenceTests` |
| 7. forward log events normally | (reconciliation loop) | `WindowReconciler.ReconciliationSession#apply` (`WindowReconciler.java:272-278`) and streaming `#applyAndDrain` (`WindowReconciler.java:287-295`), both backed by `#applyAllInto` (`WindowReconciler.java:314-331`). Live runtime loops flush each pre-HW transaction directly via `WindowTransactionWaiter#reconcileUntilHigh` and `WindowLogConsumer` while keeping `STREAM_CHECKPOINT` pinned until HW completes. Every non-watermark event is emitted as-is (before the HW at `WindowReconciler.java:406-417` after a possible collision removal, and after the HW at `WindowReconciler.java:401-404`) | Unexpected watermark token throws `WatermarkSequenceException` at `WindowReconciler.java:394-396`, and metadata-table non-WATERMARK events throw at `WindowReconciler.java:342-347` | `WindowReconcilerTests#preservesOrderedEmissionWithoutTimeTravel`, `WindowReconcilerTests#applyAndDrainStreamsPerTransactionWithoutRetainingEmittedEvents`, live convergence e2e |
| 8. begin tracking collisions at the pause position | (reconciliation loop) | Collision tracking starts when the coordinator opens the session, right after the window call and before any further log read (`DefaultDumpWindowCoordinator#openWindow`, `DefaultTargetedRepairCoordinator#openWindow`), not when the LW is observed. Observing the LW at `WindowReconciler.java:352-366` sets `lowSeen` for sequence checks only and is not forwarded downstream | Duplicate LW, or LW-after-HW, throws | `WindowReconcilerTests` ordering cases, `WindowReconcilerTests#eventsBeforeTheLowWatermarkCollideButOnlyForTheSameTableAndKey`, `WindowReconcilerCommitVisibilityGapTests` |
| 9. non-watermark event before HW, forward and maybe remove PK | (reconciliation loop) | `WindowReconciler.java:406-417` (PK collision removal and emit), for events before and after the LW alike | Metadata-table non-WATERMARK event rejected at `WindowReconciler.java:342-347` | `WindowReconcilerTests#removesSnapshotRowsThatCollideWithinWindow`, `WindowReconcilerCommitVisibilityGapTests`, `e2e/LiveMode*Convergence*` |
| 10. at HW, emit remaining and complete chunk | (reconciliation loop) | `WindowReconciler.java:367-385` (HW detect) + `WindowReconciler.java:143-162` (`emitRemainingSelectedRows`), with `chunkCompleted()` accessor at `WindowReconciler.java:301-303` | HW-before-LW or duplicate HW throws | `WindowReconcilerTests`, `e2e/LiveMode*AllTablesConvergenceTests` |
| Cross-cut, checkpoint-after-local-state ordering | none | `DefaultDumpWindowCoordinator#acknowledgeCompletedBatch` persists `completeChunk` before `runtime.acknowledge`. `openWindow` opens a `WindowReconciler.ReconciliationSession` and `WindowTransactionWaiter#reconcileUntilHigh` streams pre-HW log transactions without advancing checkpoints while waiting for `chunkCompleted()` | `chunkCompleted()` gate enforced by caller, and `RuntimeRequestPump#flushInWindowLogTransaction` never records or advances checkpoints | `RuntimeRequestPumpTests`, `e2e/InspectionMode*RestartRecoveryTests`, `e2e/InspectionMode*TargetedRepairRecoveryTests` |
| Cross-cut, restart and stale-token drainage | none | `state/h2/H2RuntimeStateStore.java` checkpoint reload. Production runtime resume path runs through `boot/NextPrimaryRuntimeSupport#runRuntimeDefault` -> `runtime/bootstrap/DbLogApplication#open` -> `runtime/bootstrap/RelationalRuntimeBootstrap`. Stale-run-id tokens are drained silently in `WindowReconciler.ReconciliationSession#applyInto` (`WindowReconciler.java:386-393`) | Schema fingerprint mismatch on resume throws `FullDumpRequiredSignal`, and blank run id still fails closed | `e2e/InspectionMode{MySql,Postgres}RestartRecoveryTests` |
| Cross-cut, runtime reopened during an open window | none | `WindowTransactionWaiter#requireWindowRun` (shared by `DefaultDumpWindowCoordinator` and `DefaultTargetedRepairCoordinator`), checked before and after each log poll. A run-id change after the window call returned fails the window as retryable because the reopened runtime restarts the log from the last checkpoint and the window's HW would never arrive. A read that reopens the runtime returns an empty poll (`RetryingWatermarkWindowRuntime`), so the window never consumes a transaction of the reopened runtime | Retryable `CoreRequestExecutionException` (retried by `runUntilStopped`, propagated by `processPendingRequests`). Dump progress restarts from the last completed boundary, repairs rerun, and the reopened runtime replays what the abandoned window applied | `core/request/WindowTransactionWaiterTests`, `core/request/DefaultDumpWindowCoordinatorTests`, `core/request/DefaultTargetedRepairCoordinatorTests`, `runtime/host/RetryingWatermarkWindowRuntimeTests` |

## Existing inline citations

Five inline `paper Algorithm 1 step N` citations exist in the repository
today. When a new citation is added to code or docs, extend the matching row
above and add the file to this list:

- `runtime/sql/BoundedSourceEventQueue.java:26` (step 1)
- `adapter/api/SourceRuntime.java:16` (step 1)
- `adapter/api/SourceChunkReader.java:15` (step 3)
- `core/request/DefaultDumpWindowCoordinator.java:223` (step 3)
- `core/request/DefaultTargetedRepairCoordinator.java:194` (step 3)

## Maintenance norm

- When a `paper Algorithm 1 step N` citation is added or removed in code
  or docs, update the corresponding row above and the list of existing
  citations.
- When a reconciler line range shifts (method extraction, reformat), resync
  the remaining exact `WindowReconciler.java:*` cells or replace them with a
  stable method anchor if the precise range no longer helps auditability.
- Rows are drift-guarded by the tests in the rightmost column. If a cited
  test class stops existing, update or remove the row instead of leaving a dead
  entry.

## Paper-vs-implementation deltas

The step map above covers **conformance** to Algorithm 1. This section covers
places where the repository implements the paper differently, adds a mechanism
to preserve a guarantee on a source that breaks one of its assumptions,
modernizes a dependency, or omits a feature the paper mentions. Each row links to
the authoritative Javadoc or operator doc for full details.

### Realized differently, same guarantee

| Paper concept | Realization here | Source |
|---|---|---|
| Step (1) "pause log event processing" | Neither adapter pauses the replication connection itself. Instead, the single loop thread stops reading the log while a window call runs. On PostgreSQL, the loop thread polls pgJDBC's replication stream directly with no queue inside DBLog, so unread messages wait in connection buffers and TCP back-pressure reaches the server. On MySQL, the binlog thread keeps reading events into `BoundedSourceEventQueue` while the loop thread stops draining it, blocking the binlog thread when the queue is full. | [SourceRuntime.java](../src/main/java/io/github/aandreakis/dblog/adapter/api/SourceRuntime.java), [PostgresLiveStreamingRuntime.java](../src/main/java/io/github/aandreakis/dblog/adapter/postgres/PostgresLiveStreamingRuntime.java), [BoundedSourceEventQueue.java](../src/main/java/io/github/aandreakis/dblog/runtime/sql/BoundedSourceEventQueue.java) |
| Window from the low to the high watermark (log events between the two watermarks remove colliding chunk rows) | The window starts at the pause position, where reading paused for the window call. Every non-watermark event read after it and before the HW removes a colliding chunk row, including events read before the LW event, while the LW only checks the watermark sequence. Because each coordinator's `openWindow` runs the window call and opens the session with no log read in between, a session sees only events read after its window call started. On a PostgreSQL primary a transaction can be in the log before the LW yet invisible to the read, so its event is still inside the window. The rule is source-neutral and MySQL windows use it too. | [WindowReconciler.java](../src/main/java/io/github/aandreakis/dblog/core/reconcile/WindowReconciler.java) class Javadoc, Generalized DBLog ([arXiv:2609.08160](https://arxiv.org/abs/2609.08160)) Section 7.3 |
| §3.1 "we assume an LSN encoded as an 8-byte monotonically increasing number" | `ChangeEvent.sourcePosition` is an opaque `SourcePosition` interface typed per adapter (`PostgresLsn`, `MySqlSourcePosition`), not a `long`. Algorithm 1 needs only monotonicity + comparability within a source, which each typed record upholds via its own `Comparable` implementation. A uniform `long` cannot losslessly cover every vendor (SQL Server's 10-byte LSN, Oracle SCNs > 2^63). Debezium's connectors diverge per-source for the same reason. | [SourcePosition.java](../src/main/java/io/github/aandreakis/dblog/core/model/SourcePosition.java), [PostgresLsn.java](../src/main/java/io/github/aandreakis/dblog/adapter/postgres/PostgresLsn.java), [MySqlSourcePosition.java](../src/main/java/io/github/aandreakis/dblog/adapter/mysql/MySqlSourcePosition.java) |

### Added to keep the guarantee

| Paper assumption | Added here | Why | Source |
|---|---|---|---|
| A chunk read that starts after the low watermark write sees every transaction logged before it (W6, "visibility order", in Generalized DBLog Section 7.3) | PostgreSQL commit-visibility check. The runtime tracks every transaction it read from the log with a row change and its changed tables, plus at each runtime instance's first dump or repair read any running transaction holding a write lock on a captured table (`pg_locks`). A dump or repair read of a table runs only after a snapshot taken after the pause shows finished all tracked transactions for that table, and the HW is written only after such a read. A failed check refuses the read and retries the request later while streaming continues. MySQL relies on `binlog_order_commits = ON` (the default) and adds no check. | A PostgreSQL primary does not guarantee W6, because a transaction reaches the logical stream once its commit record is flushed and new snapshots see it only after it leaves the ProcArray. This follows the third approach in Generalized DBLog ([arXiv:2609.08160](https://arxiv.org/abs/2609.08160)), Section 7.3, for a capture that pauses log processing, combining window-discard from the pause position, read acceptance gated on visibility of prior transactions, HW written only after an accepted read, and an initial lock capture for earlier transactions. | [adapters/postgres.md](adapters/postgres.md#commit-visibility), [PostgresVisibilityGuard.java](../src/main/java/io/github/aandreakis/dblog/adapter/postgres/internal/PostgresVisibilityGuard.java), [adapters/mysql.md](adapters/mysql.md) |

### Modernizations

| Paper choice | Choice here | Why | Source |
|---|---|---|---|
| PostgreSQL logical decoding via `wal2json` (paper, 2019) | `pgoutput` (PostgreSQL 10+ standard) | Ships with every supported PG release (14-18) with no external shared library or install step, and pgJDBC decodes its binary protocol directly. Both plugins deliver committed transactions in commit-record order, and neither changes when commits become visible on a primary (handled by the commit-visibility row above). | [adapters/postgres.md](adapters/postgres.md#why-pgoutput-rather-than-wal2json) |

### Omitted features

| Paper calls for | Shipped here | Compensating lever | Source |
|---|---|---|---|
| Active/passive HA coordinated by Zookeeper | Single-process runtime. `SourceOwnershipRepository` records a single-owner `sourceId`, and the default H2 state store holds an exclusive file lock. No leases, fence tokens, or automated takeover. | External single-instance supervisor such as Kubernetes (`replicas: 1`), systemd (`Restart=always`), Nomad single-count, or Docker Swarm / ECS single-replica, optionally paired with a lease-elector sidecar for hot failover. | [README.md](../README.md), [OPERATION.md §2.5](OPERATION.md#25-deployment-posture-and-high-availability) |
| Chunk-SELECT throttling for large-table dumps against hot sources | No runtime rate limiter. No `chunksPerSecond`, no `rowsPerSecond`, no adaptive source-feedback throttling. | `chunkSize` tuning plus stop/start the DBLog process. Chunk-level progress is persisted at batch boundaries, so restart resumes from the last completed chunk without source-side re-reading. See [CONTROL_PLANE.md §8](CONTROL_PLANE.md#8-pausing-and-resuming-dblog). | [README.md](../README.md), [OPERATION.md §2.4.1](OPERATION.md#241-throttling-dump-chunk-reads) |
| Durable DDL history / schema replay across offline periods | Fail-closed. Non-additive schema changes that occur while DBLog is offline fail startup when detected during contract bootstrap, or produce `FullDumpRequiredSignal` on the next affected request. | Operator triggers a fresh dump for affected tables. No schema-history topic. | [README.md](../README.md), [adapters/mysql.md](adapters/mysql.md), [adapters/postgres.md](adapters/postgres.md) |

### Implementation delivery contract

Algorithm 1 specifies event ordering into an output buffer rather than an
end-to-end exactly-once sink protocol. In this implementation, durable sink
delivery is **at-least-once**. The JDBC apply sink is idempotent via primary-key
upsert so replay duplicates converge at the cost of redundant writes
([JdbcApplyChangeEventSink.java](../src/main/java/io/github/aandreakis/dblog/sink/jdbc/JdbcApplyChangeEventSink.java)),
whereas the NDJSON sink appends every emitted batch so downstream consumers must
handle deduplication
([NdjsonChangeEventSink.java](../src/main/java/io/github/aandreakis/dblog/sink/ndjson/NdjsonChangeEventSink.java),
[OPERATION.md §4.3.6](OPERATION.md#436-replay-and-idempotency-model)).

When code changes touch a behavior indexed above, update the authoritative
source comment/Javadoc or linked operator/adapter document first. The one-line
summary here can then be resynced if the delta shifts.
