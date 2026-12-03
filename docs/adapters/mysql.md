# MySQL Adapter

This guide keeps the MySQL-specific information that is useful to operators and
readers evaluating the adapter. See the source Javadocs for the shared core
algorithm contract.

## Supported shape

Supported features:

- MySQL source versions verified in CI are **8.0**, **8.4**, and **9.6**
- live source capture through the MySQL binlog
- JDBC chunk reads and targeted primary-key repair reads
- one actual MySQL database per runtime request
- metadata tables in a dedicated MySQL database named **`dblog_meta`**
- durable checkpoints stored as binlog file/position plus GTID set when GTID
  mode is enabled. When a checkpoint includes a GTID set, DBLog uses GTID
  positioning as the primary resume cursor (validating `gtid_purged`
  continuity and supporting failover across binlog filename prefixes), and
  falls back to binlog file/position only when no GTID set is present

The adapter is DBLog-owned and does **not** embed Debezium.

## Required source preconditions

A MySQL source is usable only if all of the following hold:

- binary logging is enabled
- `binlog_format=ROW`
- `binlog_row_image=FULL`
- `binlog_row_metadata=FULL`
- captured-table live schema can be reconciled against the configured
  selected-column contract at startup
- all captured tables for one runtime request belong to the same actual MySQL
  database
- `binlog_order_commits=ON` (the default). DBLog relies on it but does not
  check it
- `binlog_transaction_compression=OFF` and no `PARTIAL_JSON` in
  `binlog_row_value_options` (both the defaults), and no tagged GTIDs in
  `gtid_executed` or `gtid_purged`, in every `gtid_mode`. Startup preflight
  checks the global values (see "Unsupported binlog features" below)

DBLog requires `binlog_row_metadata=FULL` because it depends on column names in
`TABLE_MAP` events so row decoding remains stable across an offline `ALTER`.

The `binlog_order_commits=ON` requirement keeps chunk reads complete. With it,
transactions commit in the storage engine in binlog order, so once the
low-watermark write returns, the chunk read sees every transaction logged
before it, including every transaction DBLog has already read from the
binlog. With it off, a chunk read can miss a change DBLog has already passed
to the sink, and the window then emits the older row after that change. DBLog
has no check that would catch this on MySQL. The PostgreSQL adapter, whose
source gives no such guarantee, checks visibility itself (see
`docs/adapters/postgres.md`).

### Transport security (TLS)

**DBLog ships no typed TLS support for the MySQL adapter.** The binlog client used for CDC capture is constructed without an SSL mode, which means it negotiates plaintext only. The chunk-read JDBC connection is opened with the operator's `dblog.source.mysql.jdbc-url` verbatim. MySQL Connector/J's TLS parameters (`?sslMode=REQUIRED`, `?trustCertificateKeyStoreUrl=…`, `?clientCertificateKeyStoreUrl=…`) work if you put them there, but DBLog does nothing to coordinate the two connections.

Practical consequences:

- A MySQL server with `require_secure_transport=ON` will **reject the binlog connection** at handshake time. The shipped DBLog cannot consume CDC from such a server. Fork if you need this.
- The chunk-read JDBC connection can be made TLS-encrypted purely through `jdbc-url` parameters, which is operator-managed and not validated by DBLog.

The shipped Docker fixtures do not enable TLS, and the `compatibilityMatrix` lane runs plaintext.

### Required user privileges

The DBLog user must hold at least:

- `REPLICATION SLAVE` and `REPLICATION CLIENT` on `*.*`
- sufficient privileges on the captured user schema(s) for chunk reads and
  metadata inspection
- sufficient privileges on `dblog_meta` for watermark and heartbeat table
  management
- `SESSION_VARIABLES_ADMIN` on MySQL 8+ (or `SUPER` on 5.7) so DBLog can
  session-scope `sql_log_bin = 0` around its own metadata bootstrap DDL

The last privilege is not strictly required for correctness. Without it, DBLog
falls back to a narrow binlog-session bypass for its own metadata bootstrap
DDL. That keeps DBLog working, but those DDL statements still land in the
binlog, which matters if other consumers or downstream replicas observe the
same stream.

## Metadata tables

The adapter uses two singleton metadata tables in `dblog_meta`:

- `watermarks`
- `heartbeats`

Their row changes are surfaced as internal DBLog control events rather than as
ordinary user-table updates. The adapter fails closed on malformed metadata
events, unexpected singleton-row behavior, same-stream heartbeat interference,
or metadata deletes. When the state store is available, these paths record a
schema-uncertainty signal before failing closed.

`dblog_meta.watermarks` is a singleton control table, not a watermark history
table. DBLog updates the single `id = 1` row for each LOW/HIGH watermark, so
`SELECT * FROM dblog_meta.watermarks` shows only the latest token. Use the tap
stream or the source binlog if you need a chronological watermark trace.

## Schema and DDL policy

The MySQL adapter does **not** ship a schema-history subsystem and does **not**
attempt to stream through captured-table DDL.

Schema policy:

- additive column adds may be reconciled at startup or across an offline
  restart if they do not break the configured selected-column contract
- non-additive changes such as type changes, renames, selected-column removals,
  or primary-key shape changes require a fresh dump
- row-state- or schema-affecting DDL observed in the live binlog with the
  captured database as the MySQL Query event default database records a
  full-dump-required signal and fails closed, including additive `ADD COLUMN`
  statements while DBLog is running
- live `TABLE_MAP` metadata that is missing a selected column records a
  table-scoped full-dump-required signal and fails closed
- live user-row tuples that are shorter than the selected-column shape from
  `TABLE_MAP` metadata record a table-scoped full-dump-required signal and
  fail closed
- live primary-key updates on captured tables record a table-scoped
  full-dump-required signal and fail closed

The MySQL live path does not parse DDL. MySQL Query events expose the session
default database and raw SQL text, not a structured target table id. As a
result, DBLog does not auto-accept online MySQL `ADD COLUMN`, even when the new
column is outside the selected replicated surface. It can also fail closed on
row-state- or schema-affecting DDL that targets an uncaptured table in the
captured database. Those false positives come from prioritizing correctness on
captured-table DDL over accepting unrelated table changes in the same MySQL
database.

The lower row decoder still maps binlog tuples by the selected contract when a
`TABLE_MAP` event exposes column names. If extra columns appear in that metadata
without a preceding unsupported Query event stopping the stream, DBLog ignores
those extra columns. That mechanical tolerance is not support for online MySQL
schema evolution. Live captured-database DDL remains a fail-closed boundary.

If the live binlog fail-closed path trips on unsupported DDL, selected-column
`TABLE_MAP` drift, selected-column row tuple drift, or a live primary-key
update, a restart with the same persisted state will resume from the
pre-failure checkpoint and replay the same event. The runtime records a
full-dump-required signal when the state store is available. Recover by
verifying or re-bootstrapping the target, clearing or replacing the persisted
runtime state/checkpoint for that source, then restarting and submitting a
fresh `ALL_TABLES` dump. The configured `dblog.runtime.state-path` is an H2
file prefix rather than a directory, so remove `<state-path>.mv.db` and any
`<state-path>.trace.db` / `<state-path>.lock.db` files, or use a new state
path.

This keeps the implementation small without a Kafka-style schema-history
dependency, at the cost of requiring operator action when schema continuity is
uncertain.

## Runtime behavior worth knowing

- one committed transaction is buffered in memory before being handed to the
  sink as a batch
- watermark and heartbeat writes happen on the same source-side SQL path as
  chunk reads
- targeted repair reuses the same watermark-window machinery as ordinary table
  dumps
- a binlog thread reads events into a bounded in-process queue, and the
  runtime's loop thread stops draining that queue while a window call runs. A
  window reconciles every log event drained after that pause position and
  before the high watermark against the chunk rows, not only the events after
  the low watermark

### Unsupported binlog features

The live binlog path does not decode the following. Each one stops the runtime
with a full-dump-required signal before anything at or past the event is
emitted or checkpointed, and the message names the setting to change:

- binlog transaction compression (`binlog_transaction_compression=ON`): a
  compressed transaction arrives as one `TRANSACTION_PAYLOAD` event
- partial JSON updates (`binlog_row_value_options=PARTIAL_JSON`): the update
  arrives as a `PARTIAL_UPDATE_ROWS_EVENT`
- tagged GTIDs (MySQL 8.4+, for example `gtid_next='AUTOMATIC:<tag>'`): the
  binlog client cannot decode the tagged GTID event. Preflight also refuses to
  start while `gtid_executed` or `gtid_purged` contains a tagged GTID, in every
  `gtid_mode`, because such a set cannot be used to resume. A stored resume
  position that contains a tag is refused too and needs a state reset and a
  fresh dump
- other undecodable events: incident events, pre-GA row events, and
  statement-format `LOAD DATA` events (even on an uncaptured database)

Both variables can also be set per session, which preflight cannot see; the
runtime then stops on the first such event.

Other limitations:

- writes logged in statement format by a session that overrides
  `binlog_format` are not supported. A statement that names a captured table
  or runs with the captured database as default database stops the runtime;
  other statement-format writes (for example through a view, trigger or stored
  routine from another database) are not captured
- captured tables must use a transactional engine such as InnoDB; tables on
  non-transactional engines such as MyISAM are not supported
- a resume without a GTID set in the checkpoint matches the binlog by file
  name and position only. After a failover or `RESET BINARY LOGS`, a file with
  the same name can hold different history, and DBLog cannot tell
- turning `gtid_mode` on while a checkpoint without GTIDs exists needs a state
  reset and a fresh dump
- unrelated DDL whose text names a captured table as `db.table`, even inside a
  string literal such as `COMMENT 'copy of appdb.widgets'`, fails closed. This
  is deliberate: DBLog does not parse SQL

Statements that are ignored rather than failing closed include `SAVEPOINT`
and `RELEASE SAVEPOINT` inside a transaction (the server leaves rolled-back
row events out of the logged transaction; a logged `ROLLBACK TO SAVEPOINT`
still fails closed), view
DDL in the form the server logs it (`CREATE ALGORITHM=... DEFINER=... SQL
SECURITY ... VIEW`), and DDL on an unrelated database issued with no default
database. ``DROP INDEX `PRIMARY` `` on a captured table fails closed like
`ALTER TABLE`; other `CREATE INDEX` and `DROP INDEX` statements are ignored.

### Temporal precision and `TIME` range limits

MySQL `DATETIME` is zone-less and normalizes to `LocalDateTime` on both the
JDBC chunk-read path and the live binlog path, independent of the JVM default
time zone. MySQL `TIMESTAMP` is UTC-stored and normalizes to UTC `Instant` on
both paths, with source SQL connections pinned to UTC. MySQL `TIME` normalizes
to `LocalTime`.

The binlog deserializer runs with
`EventDeserializer.CompatibilityMode.DATE_AND_TIME_AS_LONG_MICRO`, so
`DATETIME(4)` through `DATETIME(6)`, `TIMESTAMP(4)` through `TIMESTAMP(6)`, and
`TIME(4)` through `TIME(6)` preserve full microsecond precision on both the
JDBC chunk-read path and the live binlog path, including primary keys. The
educational tap envelope `ts` fields are separate runtime timestamps.

MySQL `TIME` outside `00:00:00..23:59:59` (legal in MySQL, which treats `TIME`
as a signed duration up to `838:59:59`) has no neutral `java.time.LocalTime`
representation, and DBLog does not reject it. The live binlog path silently
wraps such a value into a time of day (`25:00:00` arrives as `01:00:00`), so
the sink receives a wrong value. Keep duration-style `TIME` columns outside the
`00:00:00..23:59:59` range out of the replicated surface.

### Unsupported primary-key types

Schema inspection fails closed on a captured table whose primary key contains a
`FLOAT` column (including `FLOAT UNSIGNED`, `FLOAT(M,D)` and `FLOAT(p)` with
`p <= 24`) or a signed `TINYINT(1)` column (`BOOL` / `BOOLEAN` is the same
type). The keyset chunk walk cannot bound single-precision keys exactly, and
`TINYINT(1)` reads as a boolean, so distinct keys would collapse. Use `DOUBLE`,
`DECIMAL`, `TINYINT UNSIGNED` or a wider integer type for such keys. A non-key
`TINYINT(1)` column is captured as a boolean: any value other than `0` or `1`
reads as `true`.

### Text encoding assumption

The binlog deserializer reads character columns as raw bytes
(`CHAR_AND_BINARY_AS_BYTE_ARRAY`) and decodes text columns as UTF-8. Columns
stored with non-UTF-8 MySQL character sets such as `latin1` can produce
replacement characters on the binlog path and diverge from JDBC chunk reads, so
captured text columns (especially text primary keys) must use UTF-8 (`utf8mb4`
or `utf8mb3`).

### Prepared XA transactions across restarts

In-flight `XA PREPARE` branches are held in memory inside the live binlog
session rather than persisted across stream checkpoints. If an ordinary
transaction commits and advances the durable checkpoint while an `XA PREPARE`
branch is still unresolved, and DBLog restarts before `XA COMMIT`, the restarted
process cannot reconstruct the earlier prepared rows. Observing that unmatched
`XA COMMIT` fails closed and records a full-dump-required signal. A transient
reconnect of the binlog stream has the same effect as a restart: the reopened
stream starts a new session without the prepared branches.

### Known target-binding note

- The MySQL source chunk reader reads and binds `TIMESTAMP` primary keys with
  a UTC `Calendar` so keyset pagination stays invariant across JVM
  time zones. The JDBC apply sink pins MySQL target sessions to UTC
  (`time_zone = '+00:00'` and Connector/J `connectionTimeZone=UTC`), so a
  neutral `Instant` lands in a MySQL target `TIMESTAMP` unchanged.

For heap sizing guidance around large committed transactions, see
`docs/OPERATION.md` §2.4.2.

## Out of scope

The MySQL adapter does not support:

- capturing multiple actual MySQL databases in one runtime request
- replicating broad DDL
- maintaining a schema-history store
- Debezium signaling tables or a second CDC architecture inside the repo
- operating as a general-purpose MySQL CDC platform

## Read the code

If you need the implementation entry points rather than the operator guide,
start here:

- `adapter/mysql/internal/MySqlSourcePreflight.java`
- `adapter/mysql/internal/MySqlBinlogSession.java`
- `adapter/mysql/MySqlLiveStreamingRuntime.java`
- `adapter/mysql/internal/JdbcMySqlChunkReader.java`
