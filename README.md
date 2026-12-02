# DBLog: A Reference Implementation

[![CI](https://github.com/aandreakis/dblog-impl/actions/workflows/ci.yml/badge.svg)](https://github.com/aandreakis/dblog-impl/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Java 21](https://img.shields.io/badge/Java-21-orange.svg)](https://openjdk.org/projects/jdk/21/)

[DBLog Guide](https://aandreakis.com/dblog) · [Paper (arXiv)](https://arxiv.org/abs/2010.12597) · [Netflix Tech Blog](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b) · [Companion Essay](https://aandreakis.com/posts/i-vibe-coded-my-old-netflix-project)

A Java 21 reference implementation of **DBLog**, by its creator **Andreas Andreakis**. DBLog is a Change-Data-Capture (CDC) algorithm that copies the full state of a source database alongside live changes, without blocking writes or stalling change event propagation. This repository makes the published algorithm executable, inspectable, and testable against real **MySQL** (`binlog`) and **PostgreSQL** (`pgoutput`) streams.

DBLog originated at Netflix and was published in the [Netflix Technology Blog post](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b) (2019) and the [DBLog paper](https://arxiv.org/abs/2010.12597) (2020). Its watermarked-chunk mechanism later informed incremental snapshots in [Debezium](https://debezium.io/) and [Apache Flink CDC](https://nightlies.apache.org/flink/flink-cdc-docs-stable/). For a conceptual walkthrough, start with [An introduction to DBLog](https://aandreakis.com/dblog); for the companion web page and interactive Hydroscope replay, see the [dblog-impl overview](https://aandreakis.com/dblog-impl); for how this codebase was built, read [I Vibe Coded My Old Netflix Project](https://aandreakis.com/posts/i-vibe-coded-my-old-netflix-project).

[![Hydroscope terminal UI replaying a scripted showcase of DBLog low and high watermark windows reconciling change events with bounded chunk reads into one ordered sink stream](ops/tap-tui/docs/img/hero.gif)](https://aandreakis.com/dblog-impl/ops/tap-tui/docs)

*Scripted showcase replay of DBLog watermark windows reconciling change-log events with bounded chunk reads into one ordered output stream, shown in the [Hydroscope TUI](https://aandreakis.com/dblog-impl/ops/tap-tui/docs).*

## Why this exists

DBLog answers a practical CDC question: **how can a system copy table rows in
bounded chunks while live changes continue to arrive from the database log?**

Use this repository to:

- study the DBLog watermark algorithm in code,
- run MySQL/PostgreSQL fixtures end to end,
- audit the paper against executable behavior,
- inspect restart, recovery, and checkpoint behavior,
- use a compact implementation as a teaching or comparison point.

For auditors, [docs/PAPER_MAP.md](docs/PAPER_MAP.md) maps every Algorithm 1
step to code, fail-closed guards, and test locks, and tracks paper deltas
(modernizations and deliberate omissions) explicitly.

This repository is a reference implementation for study and experimentation, not a production connector. For production CDC with DBLog-based incremental snapshots, use a maintained system such as [Debezium](https://debezium.io/) or [Apache Flink CDC](https://nightlies.apache.org/flink/flink-cdc-docs-stable/).

## DBLog in one minute

A chunked snapshot can race with live log events. DBLog makes that race explicit
and deterministic:

1. **Stream live changes.** Keep consuming committed source-log transactions.
2. **Open the window.** Pause log reading and write a low watermark (`LOW`)
   row into the source metadata table.
3. **Read one chunk.** Select a bounded primary-key range into an in-memory
   buffer.
4. **Close the read.** Write a high watermark (`HIGH`) row.
5. **Reconcile on resume.** Resume reading from the pause point until `HIGH`;
   keep log events in log order and remove any buffered chunk row whose
   **table and primary key** match one of those log events.
6. **Flush and checkpoint.** When `HIGH` appears on the log stream, close the
   window, append the reconciled window batch to the sink (in-window log
   events in log order, followed by surviving chunk rows in key order;
   watermark markers are omitted), and persist completed-chunk progress before
   acknowledging the source checkpoint.

Snapshot rows are provisional. Every change the chunk read saw committed before
the high watermark, so any same-table collision event is emitted in log order no
later than `HIGH` and **by `HIGH`, the key's last emitted state from the log is
at least as new as the selected row**. In `dblog-impl`, in-window log events and
surviving chunk rows are buffered during the window and appended as one
reconciled batch when `HIGH` arrives. On PostgreSQL, the chunk read also waits
until tracked transactions already read from the log that changed the table
being read are visible to new snapshots
([commit visibility](docs/adapters/postgres.md#commit-visibility)).
For the formal algorithm and motivation, read
the [paper](https://arxiv.org/abs/2010.12597) and the
[Netflix Technology Blog post](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b).
For a paper-to-code audit map, see [docs/PAPER_MAP.md](docs/PAPER_MAP.md).

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/img/dblog-watermark-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/img/dblog-watermark-light.svg">
    <img src="docs/img/dblog-watermark-light.svg" alt="DBLog watermark reconciliation diagram: log consumption pauses while the connector writes LOW, selects chunk pk=41, 42, 43 into an in-memory buffer, and writes HIGH. On resume, same-table UPDATE pk=42 arrives inside the pause-to-HIGH collision window and evicts buffered pk=42 so the log state wins by HIGH. When HIGH arrives, the reconciled batch is emitted in logical order: in-window log events first, then surviving chunk rows pk=41 and pk=43 in key order, with watermarks omitted." width="920">
  </picture>
</p>

<p align="center"><em>In this example, log consumption pauses while the connector writes LOW, selects chunk pk=41, 42, and 43 into memory, and writes HIGH. On resume, same-table UPDATE pk=42 arrives inside the pause-to-HIGH collision window and evicts buffered pk=42 so the key's final state from the log by HIGH is at least as new as the selected row. When HIGH arrives, the reconciled batch is appended to OUTPUT in logical order (in-window log events first, then surviving chunk rows pk=41 and pk=43 in key order), and watermark markers are omitted.</em></p>

## Quick start

Prerequisites:

- Java 21
- Docker, for demos and Docker-backed tests
- Python 3.9+, for `scripts/demo/*.py`
- Rust stable only if you want to build Hydroscope

Run the shortest end-to-end demo:

```bash
python3 scripts/demo/mysql_to_postgres.py
```

On Windows:

```powershell
py -3 scripts/demo/mysql_to_postgres.py
```

The demo starts disposable local fixtures, runs DBLog on the host, submits an
`ALL_TABLES` dump through the local HTTP control plane, verifies the initial
copy, applies live source changes, and verifies convergence again. Logs are
written under `build/demo/<demo-name>/runtime.log`. Isolated demo fixture
containers stop on exit. Set `DBLOG_DEMO_KEEP_CONTAINERS=1` to leave
them running for inspection.

On a cold cache the first run pulls Docker images and can take a few minutes.
Subsequent runs are much faster. On success this demo prints
`Initial dump converged.`, then `Live changes converged.`, and ends with
`Demo succeeded.` on exit 0.

Useful verification commands:

```bash
./gradlew test                  # fast unit tests
./gradlew integrationTest       # adapter and state integration tests
./gradlew integrationTestDocker # Docker-backed adapter integration tests
./gradlew e2eTest               # inspection-mode recovery/drift/failure scenarios
./gradlew e2eTestDocker         # live Docker convergence and repair scenarios
./gradlew compatibilityMatrix   # mysql:8.0/8.4/9.6 and postgres:14-18
```

Wall times vary by hardware and Docker cache state: `test` finishes in well
under a minute, `integrationTest` and `e2eTest` typically run a few minutes,
and the Docker-backed lanes (`integrationTestDocker`, `e2eTestDocker`) are
longer because they spin up real database fixtures. `compatibilityMatrix` is
the slowest by design: it walks the full source-image matrix and can take
20+ minutes.

The fixture credentials are disposable and bind database ports to `127.0.0.1`.
Do not expose them on an untrusted network.

## What ships

| Area | Included |
| --- | --- |
| Runtime | Java 21, Spring Boot, Gradle |
| Sources | MySQL binlog streaming, PostgreSQL `pgoutput` logical replication |
| Source-image matrix | `mysql:8.0`, `mysql:8.4`, `mysql:9.6` / `postgres:14` through `postgres:18` |
| Sinks | NDJSON stream/file, typed H2 inspection sink, JDBC target apply for PostgreSQL/MySQL, explicit no-op |
| State | Embedded H2 checkpoints, schemas, requests, and chunk progress |
| Control plane | Local HTTP API for status, metrics, request submission, and inspection |
| Verification | Unit, integration, Docker-backed e2e, and source-version matrix tests |
| Visualization | Optional Hydroscope Rust TUI over an educational tap stream |

## Reading path

| Start here | Why |
| --- | --- |
| [docs/PAPER_MAP.md](docs/PAPER_MAP.md) | Every Algorithm 1 step mapped to code, fail-closed guards, and test locks, with paper deltas tracked |
| [WindowReconciler.java](src/main/java/io/github/aandreakis/dblog/core/reconcile/WindowReconciler.java) | Low/high watermark state machine and collision handling |
| [DefaultDumpWindowCoordinator.java](src/main/java/io/github/aandreakis/dblog/core/request/DefaultDumpWindowCoordinator.java) | Opens chunk windows and persists restart boundaries |
| [DefaultTargetedRepairCoordinator.java](src/main/java/io/github/aandreakis/dblog/core/request/DefaultTargetedRepairCoordinator.java) | Targeted primary-key repair through the same window machinery |
| [RuntimeRequestPump.java](src/main/java/io/github/aandreakis/dblog/runtime/loop/RuntimeRequestPump.java) | Interleaves live streaming with queued operator requests |
| [docs/OPERATION.md](docs/OPERATION.md) | Configuration, boot modes, sinks, and operational behavior |
| [docs/CONTROL_PLANE.md](docs/CONTROL_PLANE.md) | HTTP API shape and request lifecycle |
| [docs/adapters/mysql.md](docs/adapters/mysql.md) / [docs/adapters/postgres.md](docs/adapters/postgres.md) | Source-specific preconditions and limits |

Coding agents should also read [AGENTS.md](AGENTS.md).

## Run locally

Two additional Python demos cover NDJSON output and PostgreSQL-to-MySQL sync
using the same fixture flow as `mysql_to_postgres.py` above:

```bash
python3 scripts/demo/mysql_to_ndjson.py
python3 scripts/demo/postgres_to_mysql.py
```

If a demo reuses a database stack started manually with
`docker compose -f ops/docker/compose.yml up -d`, it leaves that stack running.
Stop it with `docker compose -f ops/docker/compose.yml down -v`.

To run the runtime manually against the Docker fixtures:

```bash
docker compose -f ops/docker/compose.yml up -d

./gradlew bootRun \
  --args="--spring.config.additional-location=file:./ops/docker/examples/local/mysql-to-postgres/application.properties"
```

With the local control plane enabled:

```bash
curl -sS http://127.0.0.1:8085/api/v1/runtime/status

curl -sS -X POST http://127.0.0.1:8085/api/v1/requests \
  -H 'Content-Type: application/json' \
  -d '{"scope":"ALL_TABLES"}'
```

If `8085` is in use, pass `--dblog.control-plane.port=<port>` to `bootRun` (or set
`DBLOG_CONTROL_PLANE_PORT=<port>` for the Python demos, which otherwise
auto-pick a free port and report it on stderr). Hydroscope live mode then
needs `--url http://127.0.0.1:<port>/api/v1/tap/stream` to match.

For Docker-packaged examples and fixture reset details, see
[ops/docker/README.md](ops/docker/README.md).

## Scope and boundaries

`dblog-impl` implements the 2019/2020 DBLog algorithm (chunked snapshots and targeted primary-key repair for existing keys) and does not implement the `ABSENT` / orphan-row repair extension.

Runtime boundaries:

- single process, single host: no HA, leader election, leases, or takeover protocol.
- local submit/query control plane only: no pause, resume, or cancel endpoints.
- embedded H2 state only: no distributed state store.
- MySQL and PostgreSQL sources only.
- a PostgreSQL `TRUNCATE` of a captured table is not captured, so no delete
  reaches the sinks (see [docs/adapters/postgres.md](docs/adapters/postgres.md#truncate-is-not-captured)).
- NDJSON, H2 inspection, JDBC target apply, and no-op sinks only.
- conservative schema handling: no online schema-evolution workflow, DDL replay,
  or schema-history topic.
- at-least-once delivery: JDBC apply is idempotent by primary-key upsert/delete,
  while NDJSON consumers must dedupe.

## Hydroscope

Hydroscope is a self-contained Rust/ratatui visualizer of the DBLog watermark
algorithm. Once built, the bundled demo scenarios replay deterministic windows
with no database, Java, or Docker, so you can watch chunk reads, in-window log
events, and collision-driven row drops step by step:

```bash
cd ops/tap-tui
cargo build --release --bins
./target/release/hydroscope --scenario showcase
```

The same binary attaches to a live DBLog process when started without a
scenario flag (`./target/release/hydroscope`). See
[ops/tap-tui/README.md](ops/tap-tui/README.md) for live-mode setup and the
[Hydroscope walkthrough](https://aandreakis.com/dblog-impl/ops/tap-tui/docs)
for annotated screenshots.

The tap is intentionally off by default and is for teaching only. A slow
subscriber can block the DBLog pump thread by design. See
[docs/CONTROL_PLANE.md](docs/CONTROL_PLANE.md#54-educational-tap).

## Sources

[An introduction to DBLog](https://aandreakis.com/dblog)  
Conceptual guide to DBLog, incremental snapshots in Debezium and Apache Flink CDC, and sink repairs

[dblog-impl overview](https://aandreakis.com/dblog-impl)  
Project page, interactive Hydroscope replay, and code map on aandreakis.com

[DBLog: A Watermark Based Change-Data-Capture Framework](https://arxiv.org/abs/2010.12597)  
Andreas Andreakis and Ioannis Papapanagiotou · arXiv · 2020

[DBLog: A Generic Change-Data-Capture Framework](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b)  
Andreas Andreakis and Ioannis Papapanagiotou · Netflix Technology Blog · 2019

## Maintenance posture

This repository is intentionally low-maintenance and feature-stable. Feature
requests, broad adapter/sink expansion, HA work, roadmap asks, and support
requests are out of scope. Concrete bug reports and small bug-fix pull requests
within the existing scope may be considered (see
[CONTRIBUTING.md](CONTRIBUTING.md)). Forks and private modifications are welcome
under the MIT License.

## Notice

Built from the published DBLog paper and Netflix Technology Blog post. This is an independent open-source reference implementation, not Netflix's internal production codebase, and is not affiliated with, endorsed by, or sponsored by Netflix. See [NOTICE](NOTICE) and [PATENTS.md](PATENTS.md) for provenance and third-party patent context.

## License

Released under the MIT License. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
Third-party patent context is noted informationally in [PATENTS.md](PATENTS.md).
