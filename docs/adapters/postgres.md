# PostgreSQL Adapter

This guide keeps the PostgreSQL-specific information that is useful to
operators and readers evaluating the adapter. See the source Javadocs for the
shared core algorithm contract.

## Supported shape

Supported features:

- PostgreSQL source majors verified in CI are **14** through **18**
- logical decoding uses **`pgoutput`**
- one PostgreSQL database per runtime request
- explicit-table publication contract
- logical replication slot reused across restarts
- metadata tables in schema **`dblog_meta`**
- captured user tables must use **`REPLICA IDENTITY FULL`**
- captured user tables must be **leaf tables** (no partitioned tables and no
  inheritance parents)

The adapter focuses on a narrow slice rather than trying to support every
PostgreSQL logical-replication feature.

## Why `pgoutput` Rather Than `wal2json`?

The DBLog paper describes `wal2json`, while this implementation uses `pgoutput`
instead to avoid an extra plugin dependency while keeping the same semantics.

Reasons:

- `pgoutput` ships with every supported PostgreSQL release
- no external shared library or extra install step is required
- `pgoutput` is a standard PostgreSQL logical-replication output plugin
- pgJDBC can decode the binary protocol directly
- both plugins deliver committed transactions in the order of their commit
  records. Neither changes when a commit becomes visible to the chunk read,
  which the adapter handles separately (see [Commit visibility](#commit-visibility))

## Required source preconditions

The adapter is usable only when all of the following hold:

- logical decoding is available on the source
- every captured table uses `REPLICA IDENTITY FULL`
- every captured table is a leaf table (neither a partitioned table nor a table
  with inheritance children)
- the live publication contains the captured user tables and
  `dblog_meta.watermarks`
- on the standard DBLog-managed path, the publication also contains
  `dblog_meta.heartbeats`
- the logical slot uses plugin `pgoutput`
- publication, slot, and captured tables all belong to the same database
- the runtime role has the privileges and ownership needed for the configured
  publication and slot ownership modes

The shared runtime SQL connection is expected to be:

- open
- `autoCommit=true`
- `READ_COMMITTED`

## Transport security (TLS)

**DBLog ships no typed TLS support for the PostgreSQL adapter.** Both the regular SQL connection (chunk reads, watermark writes, schema inspection, preflight) and the logical-replication connection (CDC stream via `pgoutput`) are opened with the operator's `dblog.source.postgres.jdbc-url` and `dblog.source.postgres.replication-jdbc-url` verbatim. pgJDBC's TLS parameters work because the driver parses them, while DBLog itself does nothing.

If you need TLS, configure it through the JDBC URL:

```properties
dblog.source.postgres.jdbc-url=jdbc:postgresql://host:5432/app?sslmode=verify-full&sslrootcert=/path/to/ca.crt
dblog.source.postgres.replication-jdbc-url=jdbc:postgresql://host:5432/app?sslmode=verify-full&sslrootcert=/path/to/ca.crt
```

Both URLs must carry the TLS parameters independently, because DBLog does not propagate them between connections. mTLS (`sslcert`/`sslkey`) works the same way.

The shipped Docker fixtures do not enable TLS, and the `compatibilityMatrix` lane runs plaintext.

## Runtime role and ownership

Run DBLog with a dedicated PostgreSQL role, not the `postgres` superuser. The
bundled fixture role is named `dblog`, but the name is not special.

For the default `DBLOG_MANAGED` publication and slot ownership mode, the runtime
role must:

- have `LOGIN` and `REPLICATION`
- connect to the configured database
- have `USAGE` and `CREATE` on schema `dblog_meta`
- be able to create, insert, and update `dblog_meta.watermarks` and
  `dblog_meta.heartbeats`
- own every captured user table that DBLog may add to the publication
- own the DBLog-managed publication after creation

If the `dblog_meta` schema does not yet exist, the runtime role additionally
needs `CREATE` on the database so it can create the schema on first run. The
recommended setup is to pre-create the schema with an admin connection and
grant `USAGE, CREATE` on it to the runtime role, which is what the bundled
fixture does via
`CREATE SCHEMA IF NOT EXISTS dblog_meta AUTHORIZATION dblog` in
`ops/docker/postgres/init/01-create-users.sql`.

The table-ownership rule comes from PostgreSQL itself, where the role that
creates or alters an explicit-table publication must own the tables in that
publication. If DBLog runs as a role that only has table grants, startup can
fail with `must be owner of table ...` when it creates or repairs the
publication.

Administrator connections may still perform one-time setup, fixture reset, slot
cleanup, and emergency repair out of band. They are not required for the normal
DBLog runtime path.

## Publication contract

The PostgreSQL publication contract is narrow and strict.

The publication must:

- be an exact explicit table set
- not use `FOR ALL TABLES`
- not use `TABLES IN SCHEMA`
- publish `INSERT`, `UPDATE`, and `DELETE`
- not publish `TRUNCATE`
- not use row filters
- not use column lists
- not enable `publish_via_partition_root`

DBLog-managed publications may be created or repaired inside that narrow model.
If an existing publication is already broad or schema-scoped, the adapter fails
closed rather than mutating it in place.

Because the publication does not publish `TRUNCATE`, a truncate of a captured
table never reaches DBLog. See
[`TRUNCATE` is not captured](#truncate-is-not-captured).

## Logical-slot contract

The PostgreSQL slot contract is also narrow.

The slot must:

- be a logical slot
- belong to the configured database
- use plugin `pgoutput`
- match the configured temporary / two-phase / failover flags
- be usable (`wal_status` not `lost`, blank invalidation reason)
- not already be active

A missing slot is created only when ownership is DBLog-managed.

## Metadata tables

The adapter uses two singleton metadata tables in schema `dblog_meta`:

- `watermarks`
- `heartbeats`

The publication must include `watermarks`, and the standard DBLog-managed path
also includes `heartbeats` so same-stream interference detection can see them
on the logical stream. Malformed metadata events and same-stream heartbeat
interference fail closed. When the state store is available, these paths record
a schema-uncertainty signal before failing closed.

`dblog_meta.watermarks` is a singleton control table, not a watermark history
table. DBLog updates the single `id = 1` row for each LOW/HIGH watermark, so
`SELECT * FROM dblog_meta.watermarks` shows only the latest token. Use the tap
stream or the PostgreSQL logical stream if you need a chronological watermark
trace.

## Replica-identity preflight

DBLog checks `REPLICA IDENTITY FULL` before opening the replication stream.
That gate runs up front so deferring it until the first relation or row event
cannot let the runtime open the stream and risk leaking partial results before
rejecting the table shape. The same gate refuses a captured table that is a
partitioned table or has inheritance children (see
[Commit visibility](#commit-visibility)).

## Runtime behavior worth knowing

- one committed transaction is buffered in memory before being handed to the
  sink as a batch
- watermark and heartbeat writes happen on the same source-side SQL path as
  chunk reads
- targeted repair reuses the same watermark-window machinery as ordinary table
  dumps
- log reading is a direct poll on the runtime's single loop thread, so it
  pauses while a window call runs. A window reconciles every log event read
  after that pause position and before the high watermark against the chunk
  rows, not only the events after the low watermark
- every dump or repair read waits for the commit-visibility check (see
  [Commit visibility](#commit-visibility))
- replication-slot feedback failure does not lose DBLog's durable local
  checkpoint, but it can cause WAL retention to grow on the server until the
  slot advances again

### `TIMETZ` normalization

PostgreSQL `TIMETZ` values use DBLog's neutral `TIME` representation. Both the
JDBC chunk path and the `pgoutput` streaming path preserve the value's local
wall-clock component as a `LocalTime` and discard its UTC offset.
They do not convert the value through the JVM default time zone. Because that
neutral form cannot preserve offset-sensitive identity or ordering, `TIMETZ`
columns are supported as ordinary selected values but not as primary keys on
captured tables. Schema inspection and live startup fail closed before a
replication stream is opened when a captured primary key contains `TIMETZ`.

### Unsupported primary-key types

Besides `TIMETZ`, schema inspection fails closed on a captured table whose
primary key contains a `real` (`float4`) column: the keyset chunk walk binds the
bound as a decimal, which PostgreSQL compares against the widened stored value,
so a chunk can fail to advance past a key. Use `double precision`, `numeric` or
an integer type for such keys. Primary keys with generated columns are rejected
as well, because logical replication does not publish them.

### `time(n)` precision

PostgreSQL `time(n)` values keep full **microsecond** precision on both capture
origins. `pgoutput` delivers the value as text, so the streaming path parses the
fractional second exactly. The chunk read is type-aware for the same reason. An
untyped JDBC read would yield a `java.sql.Time`, which caps at milliseconds and
would make a snapshot row disagree with a log event for the same row (MySQL
cannot match this, see `docs/adapters/mysql.md`).

One edge is inconsistent rather than supported. PostgreSQL accepts
`time '24:00:00'`, which the chunk path surfaces as `LocalTime.MAX` while the
`pgoutput` path rejects the text outright.

### Temporal normalization

`timestamp without time zone` is normalized to a zone-less `LocalDateTime` on both
capture origins. The chunk read fetches it via `getObject(col, LocalDateTime.class)`
and `pgoutput` parses the offset-less text directly into `LocalDateTime`, independent
of the JVM default time zone. `timestamp with time zone` (`timestamptz`) is
normalized to a UTC `Instant` on both origins, with the chunk read fetching
`getObject(col, OffsetDateTime.class)` and `pgoutput` parsing its offset-bearing text
into UTC `Instant`. Because chunk reads and `pgoutput` agree on both type and value,
in-window primary-key reconciliation matches across capture origins.

`DATE`, `timestamp` and `timestamptz` values `infinity` and `-infinity`, and BC
dates, are not supported. The `pgoutput` path parses dates with
`LocalDate.parse`, which rejects them, and passes such timestamps on as
unparsed text, which does not match the chunk-path value.

### Known chunk-path value defects

`float4` values are normalized to the shortest decimal that round-trips, so the
chunk path and the `pgoutput` path agree on the *number*. A driver `Float` is no
longer widened to a double first, which used to turn `0.1` into
`0.10000000149011612` on the chunk path only. They do not always agree on the
`BigDecimal` **scale**, because Java's and PostgreSQL's shortest-decimal formats
differ (`1.0f` renders as `1.0` with scale 1 through Java and `1` with scale 0
through `float4out`, and `1e-5f` as `1.0E-5` with scale 6 versus `1e-05` with
scale 5). Since `BigDecimal.equals` is scale-sensitive, a non-key `float4`
payload value can still compare unequal across capture origins. Primary keys
are not affected: a `float4` primary-key column is rejected at schema inspection
(see "Unsupported primary-key types" above).

For heap sizing guidance around large committed transactions, see
`docs/OPERATION.md` §2.4.2.

## Commit visibility

### The gap

A committing PostgreSQL transaction first flushes its commit record to WAL.
Only in a later step does it leave the ProcArray, the server's list of
transactions in progress, and only then do new snapshots see it. Logical
decoding delivers a transaction as soon as its commit record is decoded, so
DBLog can receive a transaction that a chunk read started at that moment does
not see. On a primary the gap is usually short. It grows under CPU pressure,
and it has no bound while the commit waits for a synchronous standby. With
`synchronous_standby_names` set, a transaction committed with
`synchronous_commit` `on`, `remote_write`, or `remote_apply` stays invisible
until the standby confirms it.

Unguarded, a chunk read in that gap can return a row older than a change DBLog
has already passed to the sink. If no later event for that key arrives before
the high watermark, the window emits the old row after the change, so the sink
reverts the update or a deleted row reappears until the key changes again.

### What the runtime does

- **Tracking.** The runtime tracks every transaction it reads from the stream
  that carries at least one row change (`INSERT`, `UPDATE`, or `DELETE`,
  ignoring transactions that only touch DBLog's watermark or heartbeat rows),
  with the tables of those changes, until a snapshot shows the transaction
  finished. Once finished on a primary, a transaction stays finished in every
  later snapshot.
- **Check before every dump or repair read.** No source read of a table made
  for a dump or repair runs until a snapshot taken after log reading paused
  shows finished every tracked transaction that changed that table. Only such
  a transaction can make a row of the read stale because the window removes a
  buffered row only for a log event of the same table and key. This covers the
  chunk read and the targeted repair read inside a window, and the reads
  outside a window (a table's upper-bound primary key and the remaining-work
  check). With nothing to wait for, a window runs as before. Otherwise the low-watermark `UPDATE` returns its own
  snapshot (`RETURNING pg_current_snapshot()`), so a passing check costs no
  extra round trip. If such transactions remain, one standalone
  `SELECT pg_current_snapshot()` follows right away.
- **Polling.** If such transactions still remain, the runtime polls standalone
  snapshots, every 1 ms doubling to every 50 ms, without reading the log, so
  the tracked set can only shrink. The poll budget is 1 s, doubling with each
  consecutive failed check and resetting after any passing check, also one
  with nothing tracked. It is capped at
  `C = min(20 s, (wal_sender_timeout - status interval) / 2)`, 0 (no polling)
  when that is negative, and 20 s when `wal_sender_timeout` is 0.
  `wal_sender_timeout` is read from the server. `PostgresVisibilityGuard`
  invokes the replication status keepalive callback before polling begins and
  periodically during the poll loop (at half the status interval, with a 100 ms
  floor), alongside `executeWithReplicationKeepalive` during SQL chunk,
  upper-bound, and remaining-work reads, so tight `wal_sender_timeout` settings
  do not drop the replication connection. The cap `C` still bounds total
  visibility poll time per failed check so long-invisible commits defer back to
  streaming rather than stalling the pump. If such a transaction has been
  pending longer than `C`, the check
  fails at once without polling. A later check passes once that transaction
  has finished. Under continuous writes whose commits each stay invisible
  longer than `C`, no check passes, and dumps and repairs wait until the
  delays drop below `C`.
- **Deferral.** When a check fails, the read does not run and no high
  watermark is written. A low watermark that was already written stays behind
  as an orphan token of the current run, which the next window drains. No
  progress changes. The request scheduler then defers every window-opening
  call (`TABLE` and `ALL_TABLES` chunks, `PRIMARY_KEYS` repairs) for 1 s,
  doubling to 30 s while checks keep failing, and resets the delay after the
  next completed window. Streaming continues between attempts, and request
  transitions that open no window still run.
- **Capture at the first read.** A transaction that committed before the
  stream's start point is never streamed to this runtime, yet it can still be
  invisible because a fresh slot's start point can pass a transaction still in
  the ProcArray, and a restart can resume after a commit that is not yet
  visible. So before its first dump or repair read, each runtime instance
  (first start, restart, and every in-process reopen after a lost connection)
  takes a snapshot and reads `pg_locks`. A transaction keeps the lock on its own
  id, and a lock on every table it wrote, until after it has left the
  ProcArray, so a transaction that committed before the start point and is
  still invisible is listed there with its tables. The runtime tracks every
  listed transaction that holds a lock stronger than `ROW SHARE` on a table of
  the current database and that the snapshot does not show finished, with those
  tables. `pg_locks` is readable by every role and the capture writes nothing.
  A transaction that commits later is streamed and tracked. A lock is evidence
  of a possible write rather than proof, so a strong table lock with a
  transaction id also counts.
- **Only leaf tables can be captured.** The runtime refuses to start when a
  captured table is a partitioned table or has inheritance children. Changes
  to a partition or an inheritance child are labeled with the child's own name
  (the publication contract forbids `publish_via_partition_root`), so they are
  never streamed for the parent, while dump and repair reads select without
  `ONLY` and return the children's rows, so a window would keep a parent row
  that such a change made stale. Inheritance children can also repeat a
  parent's primary key, which pagination and the window collapse. Capture the
  partitions or child tables instead. An inheritance parent's own rows cannot
  be captured. The check runs whenever a runtime opens (start, restart, or a
  reopen after a lost connection), so a captured table that gains inheritance
  children while the runtime runs is refused at its next open.
- **Mapping before acknowledgement.** Before the runtime acknowledges a log
  position, it maps every tracked stream id (32 bits) to its full 64-bit id:
  against the latest snapshot if that snapshot is at most 10 s old, otherwise
  against a new one. Until a transaction is acknowledged, the replication slot
  holds back the server's wraparound limit, so the mapping is exact however
  long the loop paused before.
- **Pruning outside checks.** The runtime also prunes the tracked set with a
  standalone snapshot after each heartbeat write, and whenever the set passes
  100,000 entries.

### What operators see

On a primary without a synchronous standby, checks normally pass at the low
watermark and dumps run as before. Dumps and repairs wait in these cases:

- **Commits waiting for a synchronous standby.** While the standby is
  unavailable, every tracked transaction stays invisible, so dumps and repairs
  of the tables those transactions changed pause until it returns, while reads
  of other tables do not wait for them. This is not new on its own because
  DBLog's watermark and heartbeat writes run at the role's `synchronous_commit`
  and already wait for the standby, which stalls the runtime loop at its next
  such write. The check's own polling writes nothing.
- **Commits that are steadily slow to become visible.** A passing check resets
  the poll budget to 1 s, and a completed window resets the scheduler's delay,
  so when commits keep taking several seconds to become visible, for example
  behind a slow synchronous standby, every chunk climbs again from a 1 s
  budget. With a steady 10 s delay, polls of 1, 2, 4 and 8 s fail, each
  followed by a deferral of the same length, and a 16 s poll passes after
  about 10 s, meaning the chunk takes about 40 s with about 25 s of it spent
  with log reading paused. Commits that each take longer than `C` stop dumps
  and repairs of the tables they changed until the delays drop.
- **Transactions in progress at a runtime's first read.** The first dump or
  repair read of a table, in each runtime instance, waits until the
  transactions that held a write lock on that table at the capture have ended:
  long write transactions, sessions idle in transaction after writing it, and
  prepared transactions that wrote it. An orphaned prepared transaction holds
  dumps and repairs of its tables until it is resolved with
  `COMMIT PREPARED` or `ROLLBACK PREPARED`. Transactions that only read, that
  hold only a transaction id or row locks (`SELECT ... FOR UPDATE`), that wrote
  only temporary tables, or that run in another database are not waited for.
  Streaming continues while dumps and repairs wait.
- **Queued requests.** The request scheduler runs requests in submission order,
  and a failed check defers every window-opening call. A dump of a table
  blocked by a held transaction therefore also holds back requests queued
  behind it, even for tables the transaction did not write.

The capture logs at INFO when it finds such transactions
(`PostgreSQL visibility capture found N running transaction(s) holding write
locks; ...`). A
failed check logs at WARN, at most once every 30 s:

```text
dump or repair read deferred: PostgreSQL transactions already processed from the log did not become visible to new snapshots within the check budget; pending transactions=N [<id> (pending <ms> ms), ...] (consecutive failed checks=K)
```

When a transaction has been pending longer than `C`, the line says instead
that one has been pending longer than the check limit. The request scheduler adds its
own WARN, also at most once every 30 s:
`dump and repair reads are waiting for processed source transactions to become
visible; retrying in <ms> ms requestId=... scope=... detail=...`.

The ids are full 64-bit transaction ids as `pg_current_snapshot()` prints
them. Their low 32 bits match `backend_xid` in `pg_stat_activity` and
`transaction` in `pg_prepared_xacts`:

```sql
SELECT pid, state, backend_xid, xact_start, wait_event_type, wait_event
  FROM pg_stat_activity
 WHERE backend_xid IS NOT NULL
 ORDER BY xact_start;
```

```sql
SELECT transaction, gid, prepared, owner, database
  FROM pg_prepared_xacts;
```

When metrics are enabled, the check registers three meters tagged
`adapter=postgres` in the runtime's Micrometer registry:

- `dblog.runtime.source_visibility.check.failures.total` counts failed checks
- `dblog.runtime.source_visibility.check.duration` measures check time, polling
  included
- `dblog.runtime.source_visibility.unconfirmed_transactions` tracks
  transactions not yet seen finished

A deferred window also counts as a failure in
`dblog.runtime.chunking.chunk_read_window.failures.total`, and a deferred read
outside a window in `dblog.runtime.chunking.chunk_read.failures.total`.

### Premises

The check is sound only when the following hold:

- **Every writer of a captured table is in the stream.** On PostgreSQL 16 and
  later the stream asks for `origin = none`, so changes applied under a
  replication origin, for example by a logical-replication subscription that
  writes into a captured table, are not streamed. Such writers are outside
  this guarantee, as they are outside capture.
- **The stream does not resume ahead of the server's WAL.** At open, when a
  local checkpoint exists, the runtime records a full-dump-required signal and
  fails startup if the checkpoint is ahead of `pg_current_wal_insert_lsn()`,
  for example right after a failover to a standby that was behind. The check
  compares positions only, not timelines, so once the promoted server has
  written past the old checkpoint it no longer detects that failover. It logs a WARN
  when the slot's `confirmed_flush_lsn` is ahead of the local checkpoint. The
  server then streams from its confirmed position and skips transactions DBLog
  never acknowledged. That can only follow an external slot advance, or
  automatic flush, which this adapter turns off.
- **Fewer than 2^31 transaction ids are assigned between a transaction getting
  its id and its first mapping.** The stream carries 32-bit ids, and each is
  mapped to the full id nearest a snapshot's upper bound, at the latest before
  its transaction is acknowledged, while the slot's `catalog_xmin` still holds
  back the server's wraparound limit.

### Automatic flush is off

The replication stream runs with pgJDBC's automatic flush turned off. With it
on, pgJDBC could raise the reported flush position on a server keepalive to
the server's send position. The server could then confirm transactions DBLog
had received but not yet acknowledged, for example ones buffered in an open
window, and a crash or reconnect would skip them.

The slot's `confirmed_flush_lsn` moves only with DBLog's acknowledgements,
which follow durable local state. While the source is idle, DBLog's own
heartbeat transactions keep it moving, so it trails the server's WAL by up to
about one heartbeat interval (`dblog.heartbeat.interval`) plus the checkpoint
flush interval (`dblog.checkpoint.max-interval`) plus the status interval
(`dblog.source.postgres.status-interval`), about 15 s with the defaults of
5 s each. The lag query below shows this as a small
`confirmed_flush_lsn_lag_bytes` on an idle source.

## Slot Lifecycle

Logical replication slots are persistent server objects. A slot whose consumer
disappears retains WAL on the source until the slot advances or is dropped.
DBLog behaves like Debezium here by creating a missing slot when DBLog-managed,
reusing it across restarts, and never dropping it automatically.

### Operator contract

Operators are responsible for slot hygiene.

Consequences:

- decommissioning DBLog requires explicit slot cleanup
- recreating local fixtures without clearing old slot/state can leave the slot
  pointing at WAL that no longer exists
- two DBLog deployments pointed at the same slot name: the second fails closed
  at startup when it finds the slot already active. A running deployment that
  reconnects with `dblog.source.postgres.retry-log-connection-loss=true` treats
  an active slot as temporarily unavailable and retries without limit, so it
  keeps waiting rather than failing
- source ids that differ only in letter case (`Orders` and `orders`) derive the
  same slot and publication names when the id is plain `[A-Za-z0-9_]+` and
  short enough to need no hash suffix. Not supported; set
  `dblog.source.postgres.slot-name` and `dblog.source.postgres.publication-name`
  explicitly for such sources

Recommended safety net:

- set `max_slot_wal_keep_size` on PostgreSQL 13+ so an abandoned slot cannot
  retain unbounded WAL forever

Useful checks:

```sql
SELECT slot_name, database, active, restart_lsn, confirmed_flush_lsn, wal_status, invalidation_reason
  FROM pg_replication_slots
 WHERE plugin = 'pgoutput';
```

```sql
SELECT slot_name,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS restart_lsn_lag_bytes,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS confirmed_flush_lsn_lag_bytes
  FROM pg_replication_slots
 WHERE plugin = 'pgoutput';
```

Decommissioning cleanup:

```sql
SELECT pg_drop_replication_slot('<slot_name>');
```

Do not drop a slot while a DBLog process is still connected.

## Schema and DDL policy

The PostgreSQL adapter does **not** ship a schema-history subsystem and does
**not** attempt broad DDL replay.

Schema policy:

- additive schema changes may be reconciled if they preserve the configured
  selected-column contract
- non-additive or continuity-breaking changes require a fresh dump
- unsupported or malformed `pgoutput` shapes fail closed
- captured-table `TRUNCATE` messages, runtime replica-identity drift,
  selected-column relation metadata drift, key-only or missing old tuples for
  captured-table `UPDATE` / `DELETE` messages, and live primary-key updates
  record a full-dump-required signal and fail closed

The `TRUNCATE` guard in that list acts only on a truncate message that reaches
the decoder. PostgreSQL sends one only for a publication that publishes
`TRUNCATE`, and the runtime checks the publication against the contract each
time it opens the stream. So the guard fires only when the publication was
changed behind that check. Under the publication contract no such message is
sent, and the truncate goes unseen (see
[`TRUNCATE` is not captured](#truncate-is-not-captured)).

The live `pgoutput` decoder maps tuple values by selected column name, so an
added unselected relation column can be ignored mechanically. Relation messages
also carry type OIDs, but this runtime does not use live relation OIDs as a
selected-column type-drift detector. Startup/restart schema inspection remains
the supported point that catches selected type, source-type, and nullability
drift. Operators should not rely on online PostgreSQL schema evolution as a
feature. Stop DBLog, change the source, verify startup reconciliation, and submit
a fresh dump when the selected contract changed or correctness is uncertain.

This keeps the implementation small without a schema-history dependency, at the
cost of requiring operator action when schema continuity is uncertain.

## Out of scope

The PostgreSQL adapter does not support:

- `FOR ALL TABLES` or schema-scoped publications
- automatic logical-slot cleanup
- broad DDL history replay
- capturing a `TRUNCATE` on a captured table
- operating as a general-purpose PostgreSQL CDC platform

### `TRUNCATE` is not captured

The publication does not publish `TRUNCATE`, so PostgreSQL sends DBLog nothing
when a captured table is truncated. The runtime keeps running and reports
nothing. DBLog emits no delete for the rows the truncate removed. A JDBC target
and the H2 inspection sink keep them, and a consumer of the NDJSON stream is
never told that they are gone. Later changes to the table still arrive. A later
dump does not remove those rows either, because a dump emits only the rows it
finds at the source.

Avoid `TRUNCATE` on captured tables and use `DELETE` where rows have to go.
`REVOKE TRUNCATE` stops other roles, but not the table's owner or a superuser.
A `BEFORE TRUNCATE` trigger that raises an error stops every role. After a
truncate, remove those rows from the target yourself, for example by emptying
a JDBC target table, and then submit a `TABLE` dump.

The MySQL adapter differs. A `TRUNCATE` in a captured database stops the runtime
(see [mysql.md](mysql.md#schema-and-ddl-policy)).

## Read the code

If you need the implementation entry points rather than the operator guide,
start here:

- `adapter/postgres/internal/PostgresSourcePreflight.java`
- `adapter/postgres/internal/JdbcPostgresPublicationManager.java`
- `adapter/postgres/internal/JdbcPostgresReplicationSlotManager.java`
- `adapter/postgres/internal/PostgresTransactionStreamingSession.java`
- `adapter/postgres/PostgresLiveStreamingRuntime.java`
- `adapter/postgres/internal/PostgresVisibilityGuard.java`
