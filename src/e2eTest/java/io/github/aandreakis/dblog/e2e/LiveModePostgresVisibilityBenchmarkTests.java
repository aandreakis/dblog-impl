package io.github.aandreakis.dblog.e2e;

import static io.github.aandreakis.dblog.testsupport.DockerAvailabilityGate.assumeDockerIsAvailable;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceAdapter;
import io.github.aandreakis.dblog.controlplane.service.ControlPlaneEventStore;
import io.github.aandreakis.dblog.core.checkpoint.CheckpointFlushPolicy;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestState;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.runtime.bootstrap.DbLogApplication;
import io.github.aandreakis.dblog.runtime.bootstrap.RelationalRuntimeAssembly;
import io.github.aandreakis.dblog.runtime.bootstrap.RelationalRuntimeBootstrap;
import io.github.aandreakis.dblog.runtime.bootstrap.RelationalRuntimeStack;
import io.github.aandreakis.dblog.runtime.observer.RuntimeLoopObserver;
import io.github.aandreakis.dblog.sink.api.ChangeEventSink;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.Tap;
import io.github.aandreakis.dblog.testsupport.LivePostgresTestContainers;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Measurement;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import jdk.jfr.Configuration;
import jdk.jfr.Recording;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Performance benchmark for the commit-visibility fix: the same code runs before and after the fix,
 * using only public APIs present on both builds.
 *
 * <p>Opt-in with {@code DBLOG_PERF_BENCH=1}. Results are appended as JSON lines to {@code
 * build/perf-bench/results.jsonl}, labelled with {@code DBLOG_PERF_LABEL}. Each repeat opens a
 * fresh DBLog runtime (new slot, new state store) on one PostgreSQL container limited to 2 CPUs
 * with {@code pg_stat_statements} loaded; the persisted heartbeat is set far in the past before
 * each open, so every runtime writes its first heartbeat at once and starts with the same
 * heartbeat phase. The production loop runs on its own thread.
 *
 * <p>Measurements:
 *
 * <ul>
 *   <li>Windows come from a recording {@link Tap}: a window starts when the low watermark has been
 *       written and ends when the reconciler receives its high watermark. Every window counts,
 *       including empty and fully collided ones; a low watermark with no high watermark write
 *       after it is an aborted attempt.
 *   <li>Visibility waits come from the meter registry passed to the stack: every meter whose name
 *       contains {@code visibility}; reported as {@code "absent"} when there is none.
 *   <li>Writers follow an open-loop schedule at a fixed total rate: write {@code i} has the intended
 *       send time {@code start + i / rate}, independent of how long earlier writes took. Each write
 *       is a single-row UPDATE stamping its intended time ({@code ts_nanos}) and actual send time
 *       ({@code issued_nanos}) from this JVM's {@code System.nanoTime()}. Latency runs from the
 *       intended time to sink arrival, so time spent behind schedule is included.
 *   <li>A timed interval {@code [t0, t1)} counts only writes whose intended time falls inside it.
 *       At {@code t1} the writers stop scheduling, finish every write intended before {@code t1},
 *       then the benchmark drains the sink and reconciles issued writes with observed log events.
 *       Resource deltas (loop CPU, source CPU, GC) cover {@code t0} to the end of the drain.
 * </ul>
 *
 * <p>Benchmarks: {@code dumpOnIdleSource}, {@code dumpUnderSteadyWrites}, {@code
 * streamingUnderSteadyWrites}, {@code openToFirstChunk}. Optional JFR recordings ({@code
 * DBLOG_PERF_JFR=1}) go to the same folder; an optional synchronous standby behind Toxiproxy is
 * enabled with {@code DBLOG_PERF_SYNC_STANDBY=1} and {@code DBLOG_PERF_STANDBY_LATENCY_MS}.
 */
@org.junit.jupiter.api.Tag("integration-docker")
@EnabledIfEnvironmentVariable(named = "DBLOG_PERF_BENCH", matches = "1")
class LiveModePostgresVisibilityBenchmarkTests {
  private static final TableId TABLE_ID = new TableId("appdb", "public", "bench");
  private static final String LABEL = env("DBLOG_PERF_LABEL", "unlabelled");
  private static final int REPEATS = Integer.parseInt(env("DBLOG_PERF_REPEATS", "5"));
  private static final int ROWS = Integer.parseInt(env("DBLOG_PERF_ROWS", "100000"));
  private static final int CHUNK_SIZE = Integer.parseInt(env("DBLOG_PERF_CHUNK", "100"));
  private static final int DUMP_WRITE_TPS = Integer.parseInt(env("DBLOG_PERF_DUMP_TPS", "2000"));
  private static final int STREAM_WRITE_TPS = Integer.parseInt(env("DBLOG_PERF_STREAM_TPS", "5000"));
  private static final int STREAM_SECONDS = Integer.parseInt(env("DBLOG_PERF_STREAM_SECONDS", "60"));
  private static final int WRITERS = Integer.parseInt(env("DBLOG_PERF_WRITERS", "8"));
  private static final boolean JFR = "1".equals(env("DBLOG_PERF_JFR", "0"));
  private static final boolean SYNC_STANDBY = "1".equals(env("DBLOG_PERF_SYNC_STANDBY", "0"));
  private static final int STANDBY_LATENCY_MS = Integer.parseInt(env("DBLOG_PERF_STANDBY_LATENCY_MS", "0"));
  private static final String TOXIPROXY_IMAGE = "ghcr.io/shopify/toxiproxy:2.12.0";
  private static final Path OUT = Path.of("build", "perf-bench");
  /** A write that starts more than this after its intended time counts as behind schedule. */
  private static final long LATE_THRESHOLD_NANOS = 1_000_000L;
  private static final Duration DRAIN_NO_PROGRESS_LIMIT = Duration.ofSeconds(30);
  private static final Duration WRITER_FINISH_LIMIT = Duration.ofSeconds(120);

  private static PostgreSQLContainer source;
  private static Network network;
  private static GenericContainer<?> toxiproxy;
  private static GenericContainer<?> standby;
  private static int runCounter;

  @TempDir Path tempDir;

  @BeforeAll
  static void startSource() throws Exception {
    assumeDockerIsAvailable();
    source =
        LivePostgresTestContainers.newContainer(
                org.testcontainers.utility.DockerImageName.parse(LivePostgresTestContainers.DEFAULT_IMAGE),
                "16",
                "16",
                "-c",
                "shared_preload_libraries=pg_stat_statements",
                "-c",
                "pg_stat_statements.track=all",
                "-c",
                "max_connections=200")
            .withCreateContainerCmdModifier(
                command -> command.getHostConfig().withNanoCPUs(2_000_000_000L));
    source.setPortBindings(List.of("127.0.0.1:" + freeLoopbackPort() + ":5432"));
    if (SYNC_STANDBY) {
      network = Network.newNetwork();
      source.withNetwork(network).withNetworkAliases("pg-primary");
    }
    source.start();
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      PostgresLiveE2eSupport.createRuntimeRole(source, statement);
      statement.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
      statement.execute(
          "CREATE TABLE public.bench (id BIGINT PRIMARY KEY, counter BIGINT NOT NULL, "
              + "ts_nanos BIGINT NOT NULL, issued_nanos BIGINT NOT NULL, payload TEXT NOT NULL)");
      statement.execute("ALTER TABLE public.bench REPLICA IDENTITY FULL");
      statement.execute(
          "INSERT INTO public.bench (id, counter, ts_nanos, issued_nanos, payload) "
              + "SELECT g, 0, 0, 0, repeat('x', 100) FROM generate_series(1, " + ROWS + ") g");
      statement.execute("VACUUM ANALYZE public.bench");
      PostgresLiveE2eSupport.transferPublicTableOwnership(statement, "bench");
    }
    if (SYNC_STANDBY) {
      startSynchronousStandby();
    }
    Files.createDirectories(OUT);
  }

  @AfterAll
  static void stopSource() {
    if (standby != null) {
      standby.stop();
    }
    if (toxiproxy != null) {
      toxiproxy.stop();
    }
    if (source != null) {
      source.stop();
    }
    if (network != null) {
      network.close();
    }
  }

  /**
   * Streams the primary to a physical standby through Toxiproxy (optional latency in each direction)
   * and makes it the synchronous standby: every commit at synchronous_commit = on, including
   * DBLog's own watermark and heartbeat writes, waits for it.
   */
  private static void startSynchronousStandby() throws Exception {
    source.execInContainer(
        "bash", "-c", "echo 'host replication all all scram-sha-256' >> \"$PGDATA/pg_hba.conf\"");
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      statement.execute("CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator'");
      statement.execute("SELECT pg_reload_conf()");
      statement.execute("SELECT pg_create_physical_replication_slot('standby_slot', true)");
    }
    toxiproxy =
        new GenericContainer<>(org.testcontainers.utility.DockerImageName.parse(TOXIPROXY_IMAGE))
            .withNetwork(network)
            .withNetworkAliases("toxiproxy")
            .withExposedPorts(8474);
    toxiproxy.setPortBindings(List.of("127.0.0.1:" + freeLoopbackPort() + ":8474"));
    toxiproxy.start();
    String api = "http://127.0.0.1:" + toxiproxy.getMappedPort(8474);
    toxiproxyPost(
        api + "/proxies",
        "{\"name\":\"standby_repl\",\"listen\":\"0.0.0.0:25536\",\"upstream\":\"pg-primary:5432\",\"enabled\":true}");
    if (STANDBY_LATENCY_MS > 0) {
      for (String stream : List.of("upstream", "downstream")) {
        toxiproxyPost(
            api + "/proxies/standby_repl/toxics",
            "{\"name\":\"latency_" + stream + "\",\"type\":\"latency\",\"stream\":\"" + stream
                + "\",\"attributes\":{\"latency\":" + STANDBY_LATENCY_MS + ",\"jitter\":0}}");
      }
    }
    standby =
        new GenericContainer<>(
                org.testcontainers.utility.DockerImageName.parse(LivePostgresTestContainers.DEFAULT_IMAGE))
            .withNetwork(network)
            .withNetworkAliases("pg-standby")
            .withEnv("POSTGRES_PASSWORD", "postgres")
            .withEnv("STANDBY_PRIMARY_HOST", "toxiproxy")
            .withEnv("STANDBY_PRIMARY_PORT", "25536")
            .withEnv("STANDBY_REPLICATION_USER", "replicator")
            .withEnv("STANDBY_REPLICATION_PASSWORD", "replicator")
            .withEnv("STANDBY_SLOT", "standby_slot")
            .withEnv("STANDBY_APPLICATION_NAME", "pg_standby")
            .withCopyToContainer(
                Transferable.of(STANDBY_ENTRYPOINT, 0755), "/usr/local/bin/standby-entrypoint.sh")
            .withCreateContainerCmdModifier(
                command -> command.withEntrypoint("/usr/local/bin/standby-entrypoint.sh"))
            // A hot standby needs these at least as high as on the primary.
            .withCommand(
                "postgres", "-c", "hot_standby=on", "-c", "max_connections=200", "-c", "max_wal_senders=16")
            .waitingFor(
                Wait.forLogMessage(".*database system is ready to accept read-only connections.*", 1)
                    .withStartupTimeout(Duration.ofMinutes(3)));
    standby.start();
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      statement.execute("ALTER SYSTEM SET synchronous_standby_names = 'pg_standby'");
      statement.execute("SELECT pg_reload_conf()");
      long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
      while (true) {
        try (ResultSet state =
            statement.executeQuery(
                "SELECT sync_state FROM pg_stat_replication WHERE application_name = 'pg_standby'")) {
          if (state.next() && "sync".equals(state.getString(1))) {
            break;
          }
        }
        if (System.nanoTime() > deadline) {
          throw new AssertionError("standby did not become synchronous");
        }
        Thread.sleep(100L);
      }
    }
  }

  private static void toxiproxyPost(String url, String body) throws Exception {
    java.net.http.HttpResponse<String> response =
        java.net.http.HttpClient.newHttpClient()
            .send(
                java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                    .header("Content-Type", "application/json")
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(body))
                    .build(),
                java.net.http.HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() / 100 != 2) {
      throw new AssertionError("toxiproxy " + url + " -> " + response.statusCode() + " " + response.body());
    }
  }

  private static final String STANDBY_ENTRYPOINT =
      String.join(
          "\n",
          "#!/bin/bash",
          "set -euo pipefail",
          ": \"${PGDATA:?PGDATA must be set}\"",
          "if [ ! -s \"${PGDATA}/PG_VERSION\" ]; then",
          "  parent=\"$(dirname \"${PGDATA}\")\"; mkdir -p \"${parent}\"; chown postgres:postgres \"${parent}\"",
          "  staging=\"${PGDATA}.basebackup\"; rm -rf \"${staging}\"",
          "  until gosu postgres pg_isready -q -h \"${STANDBY_PRIMARY_HOST}\" -p \"${STANDBY_PRIMARY_PORT}\"; do sleep 1; done",
          "  PGPASSWORD=\"${STANDBY_REPLICATION_PASSWORD}\" gosu postgres pg_basebackup -h \"${STANDBY_PRIMARY_HOST}\" \\",
          "    -p \"${STANDBY_PRIMARY_PORT}\" -U \"${STANDBY_REPLICATION_USER}\" --no-password -D \"${staging}\" \\",
          "    -X stream -S \"${STANDBY_SLOT}\" --checkpoint=fast",
          "  cat >> \"${staging}/postgresql.auto.conf\" <<CONF",
          "primary_conninfo = 'host=${STANDBY_PRIMARY_HOST} port=${STANDBY_PRIMARY_PORT} user=${STANDBY_REPLICATION_USER} password=${STANDBY_REPLICATION_PASSWORD} application_name=${STANDBY_APPLICATION_NAME}'",
          "primary_slot_name = '${STANDBY_SLOT}'",
          "CONF",
          "  touch \"${staging}/standby.signal\"; chown -R postgres:postgres \"${staging}\"; chmod 0700 \"${staging}\"",
          "  rm -rf \"${PGDATA}\"; mv \"${staging}\" \"${PGDATA}\"",
          "fi",
          "exec docker-entrypoint.sh \"$@\"",
          "");

  // ---------------------------------------------------------------------------------------------

  @Test
  void dumpOnIdleSource() throws Exception {
    String benchmark = "dumpOnIdleSource";
    for (int repeat = 1; repeat <= REPEATS; repeat++) {
      try (Runtime runtime = Runtime.open(tempDir, "idle" + repeat)) {
        runtime.dump(); // warm-up: JIT, buffers, plans
        resetStatements();
        Run run = runtime.beginRun(benchmark, repeat);
        long t0 = System.nanoTime();
        runtime.dump();
        long t1 = System.nanoTime();
        Map<String, Object> metrics = run.dumpMetrics(t1 - t0);
        metrics.putAll(run.finish());
        record(benchmark, repeat, metrics, statementStats());
      }
    }
  }

  @Test
  void dumpUnderSteadyWrites() throws Exception {
    String benchmark = "dumpUnderSteadyWrites";
    for (int repeat = 1; repeat <= REPEATS; repeat++) {
      try (Runtime runtime = Runtime.open(tempDir, "dumpload" + repeat)) {
        runtime.dump();
        try (Writers writers = Writers.start(DUMP_WRITE_TPS)) {
          runtime.streamFor(Duration.ofSeconds(5)); // reach a steady state
          resetStatements();
          Run run = runtime.beginRun(benchmark, repeat);
          long t0 = runtime.sink.startInterval();
          runtime.dump();
          long t1 = System.nanoTime();
          Map<String, Object> metrics = run.dumpMetrics(t1 - t0);
          metrics.putAll(runtime.stopWritersAndReconcile(writers, t0, t1));
          metrics.putAll(run.finish());
          record(benchmark, repeat, metrics, statementStats());
          assertNoMissingEvents(metrics);
        }
      }
    }
  }

  @Test
  void streamingUnderSteadyWrites() throws Exception {
    String benchmark = "streamingUnderSteadyWrites";
    for (int repeat = 1; repeat <= REPEATS; repeat++) {
      try (Runtime runtime = Runtime.open(tempDir, "stream" + repeat)) {
        try (Writers writers = Writers.start(STREAM_WRITE_TPS)) {
          runtime.streamFor(Duration.ofSeconds(5));
          resetStatements();
          Run run = runtime.beginRun(benchmark, repeat);
          long t0 = runtime.sink.startInterval();
          runtime.streamFor(Duration.ofSeconds(STREAM_SECONDS));
          long t1 = System.nanoTime();
          long loopEventsInInterval = runtime.sink.logEvents.get() - run.logEventsBefore;
          Map<String, Object> metrics = new LinkedHashMap<>();
          metrics.put("seconds", round((t1 - t0) / 1e9));
          metrics.put("loopEventsPerSecond", round(perSecond(loopEventsInInterval, t1 - t0)));
          metrics.putAll(runtime.stopWritersAndReconcile(writers, t0, t1));
          metrics.putAll(run.finish());
          record(benchmark, repeat, metrics, statementStats());
          assertNoMissingEvents(metrics);
        }
      }
    }
  }

  @Test
  void openToFirstChunk() throws Exception {
    String benchmark = "openToFirstChunk";
    for (int repeat = 1; repeat <= REPEATS; repeat++) {
      resetHeartbeatPhase();
      long started = System.nanoTime();
      try (Runtime runtime = Runtime.connect(tempDir, "open" + repeat)) {
        long opened = System.nanoTime();
        Run run = runtime.beginRun(benchmark, repeat);
        long submitted = System.nanoTime();
        runtime.dump();
        long firstLow = runtime.tap.firstLowWrittenAt();
        long firstChunk = runtime.tap.firstChunkCompletedAt();
        if (firstLow < 0 || firstChunk < 0) {
          throw new AssertionError(
              "dump completed without an observed first window (firstLow=" + firstLow
                  + ", firstChunk=" + firstChunk + ")");
        }
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("openMs", round((opened - started) / 1e6));
        metrics.put("submitToFirstLowWatermarkMs", round((firstLow - submitted) / 1e6));
        metrics.put("submitToFirstChunkMs", round((firstChunk - submitted) / 1e6));
        metrics.put("openToFirstChunkMs", round((firstChunk - started) / 1e6));
        metrics.putAll(run.finish());
        record(benchmark, repeat, metrics, Map.of());
      }
    }
  }

  private static void assertNoMissingEvents(Map<String, Object> metrics) {
    Object missing = metrics.get("writesMissingAtSink");
    if (!(missing instanceof Number number) || number.longValue() != 0) {
      throw new AssertionError("issued writes missing at the sink after the drain: " + missing);
    }
  }

  // ---------------------------------------------------------------------------------------------

  /**
   * One DBLog runtime on its own slot and state store. The production loop ({@code
   * RuntimeRequestPump.runUntilStopped}) runs on its own thread for the runtime's lifetime; the
   * test thread submits requests through the application, as the control plane does.
   */
  private static final class Runtime implements AutoCloseable {
    final DbLogApplication<SourceTransaction<?>> app;
    final RelationalRuntimeStack<SourceTransaction<?>> stack;
    final BenchSink sink;
    final RecordingTap tap;
    final MeterRegistry meters;
    final H2RuntimeStateStore stateStore;
    final String slot;
    final Thread loop;
    final AtomicReference<Throwable> loopFailure = new AtomicReference<>();

    private Runtime(
        DbLogApplication<SourceTransaction<?>> app,
        RelationalRuntimeStack<SourceTransaction<?>> stack,
        BenchSink sink,
        RecordingTap tap,
        MeterRegistry meters,
        H2RuntimeStateStore stateStore,
        String slot) {
      this.app = app;
      this.stack = stack;
      this.sink = sink;
      this.tap = tap;
      this.meters = meters;
      this.stateStore = stateStore;
      this.slot = slot;
      this.loop =
          new Thread(
              () -> {
                try {
                  stack.requestPump().runUntilStopped(stack.coordinator(), "bench-streaming");
                } catch (Throwable failure) {
                  loopFailure.set(failure);
                }
              },
              "bench-dblog-loop");
      this.loop.start();
    }

    /** Resets the heartbeat phase, then connects. */
    static Runtime open(Path tempDir, String name) throws Exception {
      resetHeartbeatPhase();
      return connect(tempDir, name);
    }

    static Runtime connect(Path tempDir, String name) throws Exception {
      int run = ++runCounter;
      String slot = "bench_slot_" + run;
      RelationalSourceConfig config =
          PostgresLiveE2eSupport.sourceConfig(
              source, "bench" + run, List.of("public.bench"), "bench_pub_" + run, slot);
      BenchSink sink = new BenchSink();
      RecordingTap tap = new RecordingTap();
      MeterRegistry meters = newMeterRegistry();
      H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("state-" + name));
      PostgresSourceAdapter adapter = new PostgresSourceAdapter();
      // The adapter reports watermark writes to the bootstrap's tap and the reconciler reports
      // watermark receipts to the assembly's tap, so the same tap goes to both; the registry goes
      // everywhere a public API takes one, so adapter meters appear wherever a build registers them.
      RelationalRuntimeBootstrap.BootstrappedSession bootstrapped =
          new RelationalRuntimeBootstrap()
              .open(
                  new RelationalRuntimeBootstrap.BootstrapRequest(
                      adapter, config, stateStore, sink, meters, tap));
      @SuppressWarnings("unchecked")
      RelationalRuntimeStack<SourceTransaction<?>> stack =
          (RelationalRuntimeStack<SourceTransaction<?>>)
              RelationalRuntimeAssembly.forBootstrappedSession(
                  bootstrapped,
                  stateStore,
                  adapter.key(),
                  config.sourceId(),
                  CHUNK_SIZE,
                  Duration.ofSeconds(30),
                  Duration.ofMillis(1),
                  CheckpointFlushPolicy.defaults(),
                  RuntimeLoopObserver.noop(),
                  meters,
                  tap);
      DbLogApplication<SourceTransaction<?>> app =
          new DbLogApplication<>(
              DbLogApplication.DEFAULT_BOOT_MODE,
              adapter.displayName(),
              config.sourceId(),
              stateStore,
              stack,
              null,
              ControlPlaneEventStore.noop(),
              meters,
              adapter.key());
      return new Runtime(app, stack, sink, tap, meters, stateStore, slot);
    }

    long loopCpuNanos() {
      return ManagementFactory.getThreadMXBean().getThreadCpuTime(loop.threadId());
    }

    private void checkLoop() {
      if (loopFailure.get() != null) {
        throw new AssertionError("DBLog loop failed", loopFailure.get());
      }
      if (!loop.isAlive()) {
        throw new AssertionError("DBLog loop stopped");
      }
    }

    void dump() throws Exception {
      DumpRequest request = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
      long deadline = System.nanoTime() + Duration.ofMinutes(15).toNanos();
      while (true) {
        checkLoop();
        DumpRequestState state =
            stateStore.dumpRequests().loadStatus(request.requestId()).map(status -> status.state()).orElse(null);
        if (state == DumpRequestState.COMPLETED) {
          return;
        }
        if (state == DumpRequestState.FAILED) {
          throw new AssertionError("dump request failed");
        }
        if (System.nanoTime() > deadline) {
          throw new AssertionError("dump did not complete within 15 minutes");
        }
        LockSupport.parkNanos(1_000_000L);
      }
    }

    void streamFor(Duration duration) {
      long deadline = System.nanoTime() + duration.toNanos();
      while (System.nanoTime() < deadline) {
        checkLoop();
        LockSupport.parkNanos(Math.min(50_000_000L, Math.max(0, deadline - System.nanoTime())));
      }
    }

    Run beginRun(String benchmark, int repeat) throws Exception {
      return new Run(this, benchmark, repeat);
    }

    /**
     * Stops the writers at {@code t1}, waits until the sink has seen every write intended inside
     * {@code [t0, t1)} (or until it makes no progress for {@link #DRAIN_NO_PROGRESS_LIMIT}), and
     * reconciles issued writes with observed log events.
     */
    Map<String, Object> stopWritersAndReconcile(Writers writers, long t0, long t1) {
      writers.stopAt(t1);
      long[] issued = writers.intendedTimes(t0, t1);
      long drainStarted = System.nanoTime();
      long lastProgress = drainStarted;
      long lastMissing = -1;
      while (true) {
        checkLoop();
        // Wait for the identities of the expected writes, not for a count: an observed write
        // intended outside [t0, t1) must not stand in for one still in flight.
        long missing =
            (long) reconcile(issued, sink.observedIntendedTimes(t0, t1)).get("writesMissingAtSink");
        if (missing == 0) {
          break;
        }
        long now = System.nanoTime();
        if (missing != lastMissing) {
          lastMissing = missing;
          lastProgress = now;
        } else if (now - lastProgress > DRAIN_NO_PROGRESS_LIMIT.toNanos()) {
          break;
        }
        LockSupport.parkNanos(5_000_000L);
      }
      long drained = System.nanoTime();
      Map<String, Object> metrics = new LinkedHashMap<>();
      metrics.putAll(writers.summary(t0, t1));
      metrics.put("drainMs", round((drained - drainStarted) / 1e6));
      metrics.putAll(reconcile(issued, sink.observedIntendedTimes(t0, t1)));
      metrics.putAll(sink.latencySummaries(t0, t1));
      return metrics;
    }

    long slotLagBytes() throws Exception {
      try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
          PreparedStatement statement =
              admin.prepareStatement(
                  "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint "
                      + "FROM pg_replication_slots WHERE slot_name = ?")) {
        statement.setString(1, slot);
        try (ResultSet rows = statement.executeQuery()) {
          return rows.next() ? rows.getLong(1) : -1;
        }
      }
    }

    @Override
    public void close() throws Exception {
      stack.requestPump().requestStop();
      loop.join(Duration.ofSeconds(30).toMillis());
      try {
        app.close();
      } finally {
        stateStore.close();
        try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
            Statement statement = admin.createStatement()) {
          statement.execute(
              "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                  + "WHERE slot_name = '" + slot + "' AND NOT active");
        }
      }
    }
  }

  /**
   * State captured at the start of a timed interval: resets the tap, starts JFR, and snapshots the
   * counters whose deltas are reported by {@link #finish()}.
   */
  private static final class Run {
    final Runtime runtime;
    final String benchmark;
    final int repeat;
    final long selectRowsBefore;
    final long logEventsBefore;
    final long loopCpuBefore;
    final long sourceCpuMicrosBefore;
    final long[] gcBefore;
    final Map<String, double[]> visibilityBefore;
    final Recording jfr;

    Run(Runtime runtime, String benchmark, int repeat) throws Exception {
      this.runtime = runtime;
      this.benchmark = benchmark;
      this.repeat = repeat;
      runtime.tap.reset();
      this.visibilityBefore = visibilityCounters(runtime.meters);
      this.sourceCpuMicrosBefore = sourceCpuMicros();
      this.gcBefore = gcCountAndMillis();
      this.selectRowsBefore = runtime.sink.selectRows.get();
      this.logEventsBefore = runtime.sink.logEvents.get();
      this.loopCpuBefore = runtime.loopCpuNanos();
      this.jfr = startJfr(benchmark, repeat);
    }

    /** Dump metrics for a dump that took {@code elapsedNanos}; fails if no chunk completed. */
    Map<String, Object> dumpMetrics(long elapsedNanos) {
      long chunkRows = runtime.sink.selectRows.get() - selectRowsBefore;
      Map<String, Object> windows = runtime.tap.summary();
      if (((Number) windows.get("chunksCompleted")).longValue() == 0) {
        throw new AssertionError("dump completed without an observed completed chunk");
      }
      Map<String, Object> metrics = new LinkedHashMap<>();
      metrics.put("dumpSeconds", round(elapsedNanos / 1e9));
      metrics.put("chunkRows", chunkRows);
      metrics.put("chunkRowsPerSecond", round(perSecond(chunkRows, elapsedNanos)));
      metrics.putAll(windows);
      return metrics;
    }

    /** Resource deltas since the start of the run, visibility meters, slot lag and heap. */
    Map<String, Object> finish() throws Exception {
      long loopCpu = runtime.loopCpuNanos() - loopCpuBefore;
      long logEvents = runtime.sink.logEvents.get() - logEventsBefore;
      long sourceCpuAfter = sourceCpuMicros();
      long[] gcAfter = gcCountAndMillis();
      stopJfr(jfr, benchmark, repeat);
      Map<String, Object> metrics = new LinkedHashMap<>();
      metrics.put("loopCpuMs", round(loopCpu / 1e6));
      metrics.put("logEventsDuringRun", logEvents);
      metrics.put("loopCpuMicrosPerLogEvent", logEvents == 0 ? "absent" : round(loopCpu / 1e3 / logEvents));
      metrics.put(
          "sourceCpuMs",
          sourceCpuMicrosBefore < 0 || sourceCpuAfter < 0
              ? "absent"
              : round((sourceCpuAfter - sourceCpuMicrosBefore) / 1e3));
      metrics.put("gcCount", gcAfter[0] - gcBefore[0]);
      metrics.put("gcMs", gcAfter[1] - gcBefore[1]);
      metrics.put(
          "heapUsedAfterRunMb",
          round(ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed() / 1048576.0));
      metrics.put("slotLagBytesAtEnd", runtime.slotLagBytes());
      metrics.put("visibilityMeters", visibilityMeters(runtime.meters, visibilityBefore));
      return metrics;
    }
  }

  /**
   * Records watermark windows and chunk completions. Window and chunk callbacks arrive on the loop
   * thread; the test thread resets and reads, so those methods synchronize.
   */
  private static final class RecordingTap implements Tap {
    private final LongSamples windows = new LongSamples();
    private final Map<String, Long> lowWrittenByHighToken = new HashMap<>();
    private long currentLowAt = -1;
    private boolean currentHasHigh;
    private long lowsWritten;
    private long abortedBeforeHighWrite;
    private long chunksCompleted;
    private long chunksWithoutSelectRows;
    private long chunkCollisions;
    private long firstLowAt = -1;
    private long firstChunkCompletedAt = -1;

    synchronized void reset() {
      windows.clear();
      lowWrittenByHighToken.clear();
      currentLowAt = -1;
      currentHasHigh = false;
      lowsWritten = 0;
      abortedBeforeHighWrite = 0;
      chunksCompleted = 0;
      chunksWithoutSelectRows = 0;
      chunkCollisions = 0;
      firstLowAt = -1;
      firstChunkCompletedAt = -1;
    }

    synchronized long firstLowWrittenAt() {
      return firstLowAt;
    }

    synchronized long firstChunkCompletedAt() {
      return firstChunkCompletedAt;
    }

    synchronized Map<String, Object> summary() {
      boolean openWithoutHigh = currentLowAt >= 0 && !currentHasHigh;
      Map<String, Object> out = new LinkedHashMap<>();
      out.putAll(percentiles("windowMs", windows.toArray(), 1e6));
      out.put("windowAttempts", lowsWritten);
      out.put("windowAttemptsAborted", abortedBeforeHighWrite + (openWithoutHigh ? 1 : 0));
      out.put("windowsHighWrittenNotReceived", (long) lowWrittenByHighToken.size());
      out.put("chunksCompleted", chunksCompleted);
      out.put("chunksWithoutSelectRows", chunksWithoutSelectRows);
      out.put("chunkCollisions", chunkCollisions);
      return out;
    }

    @Override
    public synchronized void onWatermarkWritten(WatermarkLevel level, WatermarkToken token) {
      long now = System.nanoTime();
      if (level == WatermarkLevel.LOW) {
        if (currentLowAt >= 0 && !currentHasHigh) {
          abortedBeforeHighWrite++;
        }
        currentLowAt = now;
        currentHasHigh = false;
        lowsWritten++;
        if (firstLowAt < 0) {
          firstLowAt = now;
        }
      } else if (currentLowAt >= 0 && !currentHasHigh) {
        lowWrittenByHighToken.put(token.value(), currentLowAt);
        currentHasHigh = true;
      }
    }

    @Override
    public synchronized void onWatermarkReceived(
        WatermarkLevel level, WatermarkToken token, SourcePosition lsn) {
      if (level != WatermarkLevel.HIGH) {
        return;
      }
      Long lowAt = lowWrittenByHighToken.remove(token.value());
      if (lowAt != null) {
        windows.add(System.nanoTime() - lowAt);
      }
    }

    @Override
    public synchronized void onChunkCompleted(
        String requestId, Chunk chunk, List<ChangeEvent> emittedEvents, SourcePosition hwLsn) {
      chunksCompleted++;
      if (firstChunkCompletedAt < 0) {
        firstChunkCompletedAt = System.nanoTime();
      }
      if (emittedEvents.stream().noneMatch(event -> event.captureOrigin() == CaptureOrigin.SELECT)) {
        chunksWithoutSelectRows++;
      }
    }

    @Override
    public synchronized void onChunkCollision(
        TableSchema schema, ImmutableRowImage removedRow, ChangeEvent cause) {
      chunkCollisions++;
    }

    @Override
    public void onSinkBatchStart() {}

    @Override
    public void onSinkBatchCommit() {}

    @Override
    public void onSinkEvent(ChangeEvent event, String sinkName) {}

    @Override
    public void onCdcBatch(List<ChangeEvent> events) {}

    @Override
    public void onChunkSelected(String requestId, Chunk chunk) {}

    @Override
    public void onCheckpointAdvanced(SourcePosition position, int bufferedEvents, String reason) {}

    @Override
    public void onRequestTransition(
        String requestId,
        DumpScope scope,
        TableId table,
        DumpRequestState previous,
        DumpRequestState current,
        String reason) {}

    @Override
    public void onError(String exceptionClass, String message, Map<String, Object> context) {}
  }

  /**
   * Counts chunk rows and log events, and keeps the stamps of log events from writes intended at or
   * after the current interval start ({@link #startInterval}).
   */
  private static final class BenchSink implements ChangeEventSink {
    final AtomicLong selectRows = new AtomicLong();
    final AtomicLong logEvents = new AtomicLong();
    private long intervalStart = Long.MAX_VALUE;
    private final LongSamples intended = new LongSamples();
    private final LongSamples issued = new LongSamples();
    private final LongSamples arrived = new LongSamples();

    @Override
    public synchronized void appendEvents(List<ChangeEvent> batch) {
      long now = System.nanoTime();
      for (ChangeEvent event : batch) {
        if (!event.tableId().equals(TABLE_ID)) {
          continue;
        }
        if (event.captureOrigin() == CaptureOrigin.SELECT) {
          selectRows.incrementAndGet();
          continue;
        }
        logEvents.incrementAndGet();
        if (event.afterRow() == null) {
          continue;
        }
        long intendedAt = longColumn(event.afterRow(), "ts_nanos");
        if (intendedAt != 0 && intendedAt >= intervalStart) {
          intended.add(intendedAt);
          issued.add(longColumn(event.afterRow(), "issued_nanos"));
          arrived.add(now);
        }
      }
    }

    /** Starts recording and returns t0, sampled under the lock so no qualifying event is lost. */
    synchronized long startInterval() {
      long t0 = System.nanoTime();
      intervalStart = t0;
      intended.clear();
      issued.clear();
      arrived.clear();
      return t0;
    }

    /** Intended times of the observed writes intended inside {@code [t0, t1)}. */
    synchronized long[] observedIntendedTimes(long t0, long t1) {
      LongSamples out = new LongSamples();
      for (int i = 0; i < intended.size(); i++) {
        long at = intended.get(i);
        if (at >= t0 && at < t1) {
          out.add(at);
        }
      }
      return out.toArray();
    }

    /**
     * {@code logLatency}: intended send time to sink arrival (includes time behind schedule).
     * {@code serviceLatency}: actual send time to sink arrival.
     */
    synchronized Map<String, Object> latencySummaries(long t0, long t1) {
      LongSamples fromIntendedSamples = new LongSamples();
      LongSamples fromIssuedSamples = new LongSamples();
      for (int i = 0; i < intended.size(); i++) {
        long at = intended.get(i);
        if (at >= t0 && at < t1) {
          fromIntendedSamples.add(arrived.get(i) - at);
          fromIssuedSamples.add(arrived.get(i) - issued.get(i));
        }
      }
      long[] fromIntended = fromIntendedSamples.toArray();
      long[] fromIssued = fromIssuedSamples.toArray();
      Map<String, Object> out = new LinkedHashMap<>();
      out.putAll(percentiles("logLatencyMs", fromIntended, 1e6));
      out.putAll(percentiles("serviceLatencyMs", fromIssued, 1e6));
      return out;
    }

    private static long longColumn(ImmutableRowImage row, String column) {
      return new BigDecimal(String.valueOf(row.get(column))).longValue();
    }
  }

  /**
   * Open-loop writers: a shared schedule at a fixed total rate, served by {@link #WRITERS} threads
   * on their own administrator connections. A free thread takes the next scheduled write, waits for
   * its intended time if it is early, and sends it at once if it is late.
   */
  private static final class Writers implements AutoCloseable {
    private final long ratePerSecond;
    private final long startNanos = System.nanoTime();
    private final AtomicLong nextIndex = new AtomicLong();
    private volatile long stopAtNanos = Long.MAX_VALUE;
    private volatile boolean abandon;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final List<Thread> threads = new ArrayList<>();
    private final List<WriteLog> logs = new ArrayList<>();
    private boolean stopped;

    private Writers(long ratePerSecond) {
      this.ratePerSecond = ratePerSecond;
    }

    static Writers start(int totalTps) {
      Writers writers = new Writers(totalTps);
      for (int i = 0; i < WRITERS; i++) {
        WriteLog log = new WriteLog();
        writers.logs.add(log);
        Thread thread = new Thread(() -> writers.run(log), "bench-writer-" + i);
        writers.threads.add(thread);
        thread.start();
      }
      return writers;
    }

    long intendedTime(long index) {
      return startNanos + index * 1_000_000_000L / ratePerSecond;
    }

    /** Smallest schedule index whose intended time is at or after {@code nanos}. */
    long firstIndexAtOrAfter(long nanos) {
      long index = Math.max(0, (nanos - startNanos) * ratePerSecond / 1_000_000_000L);
      while (intendedTime(index) < nanos) {
        index++;
      }
      while (index > 0 && intendedTime(index - 1) >= nanos) {
        index--;
      }
      return index;
    }

    private void run(WriteLog log) {
      try (Connection connection = PostgresLiveE2eSupport.openAdminConnection(source);
          PreparedStatement update =
              connection.prepareStatement(
                  "UPDATE public.bench SET counter = counter + 1, ts_nanos = ?, issued_nanos = ? "
                      + "WHERE id = ?")) {
        while (true) {
          long intended = intendedTime(nextIndex.getAndIncrement());
          long now = System.nanoTime();
          while (now < intended && intended < stopAtNanos && !abandon) {
            LockSupport.parkNanos(intended - now);
            now = System.nanoTime();
          }
          if (abandon || intended >= stopAtNanos) {
            return;
          }
          update.setLong(1, intended);
          update.setLong(2, now);
          update.setLong(3, 1 + ThreadLocalRandom.current().nextInt(ROWS));
          update.executeUpdate();
          log.add(intended, now, System.nanoTime());
        }
      } catch (Throwable ex) {
        failure.compareAndSet(null, ex);
      }
    }

    /**
     * Stops scheduling at {@code t1}: writes intended before it are still sent (they belong to the
     * timed interval); after {@link #WRITER_FINISH_LIMIT} the rest are abandoned and reported.
     */
    void stopAt(long t1) {
      if (stopped) {
        return;
      }
      stopped = true;
      stopAtNanos = t1;
      long deadline = System.nanoTime() + WRITER_FINISH_LIMIT.toNanos();
      try {
        for (Thread thread : threads) {
          long remainingMillis = Math.max(1, (deadline - System.nanoTime()) / 1_000_000L);
          thread.join(remainingMillis);
        }
        abandon = true;
        for (Thread thread : threads) {
          thread.join(Duration.ofSeconds(30).toMillis());
          if (thread.isAlive()) {
            throw new AssertionError("writer did not stop: " + thread.getName());
          }
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError("interrupted while stopping writers", interrupted);
      }
      if (failure.get() != null) {
        throw new AssertionError("writer failed", failure.get());
      }
    }

    /** Intended times of writes sent whose intended time lies in {@code [t0, t1)}. */
    long[] intendedTimes(long t0, long t1) {
      LongSamples out = new LongSamples();
      for (WriteLog log : logs) {
        for (int i = 0; i < log.intended.size(); i++) {
          long intended = log.intended.get(i);
          if (intended >= t0 && intended < t1) {
            out.add(intended);
          }
        }
      }
      return out.toArray();
    }

    Map<String, Object> summary(long t0, long t1) {
      long scheduled = firstIndexAtOrAfter(t1) - firstIndexAtOrAfter(t0);
      long sent = 0;
      long completedInInterval = 0;
      long late = 0;
      long maxLag = 0;
      for (WriteLog log : logs) {
        for (int i = 0; i < log.intended.size(); i++) {
          long intended = log.intended.get(i);
          long completed = log.completed.get(i);
          if (completed >= t0 && completed < t1) {
            completedInInterval++;
          }
          if (intended < t0 || intended >= t1) {
            continue;
          }
          sent++;
          long lag = log.sent.get(i) - intended;
          if (lag > LATE_THRESHOLD_NANOS) {
            late++;
          }
          maxLag = Math.max(maxLag, lag);
        }
      }
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("writerTargetTps", ratePerSecond);
      out.put("writerThreads", WRITERS);
      out.put("writerAchievedTps", round(perSecond(completedInInterval, t1 - t0)));
      out.put("writesScheduled", scheduled);
      out.put("writesSent", sent);
      out.put("writesAbandoned", scheduled - sent);
      out.put("writesBehindScheduleOver1ms", late);
      out.put("writerMaxScheduleLagMs", round(maxLag / 1e6));
      return out;
    }

    @Override
    public void close() {
      stopAt(System.nanoTime());
    }

    /** Per-thread record of sent writes: intended, sent and completed times. */
    private static final class WriteLog {
      final LongSamples intended = new LongSamples();
      final LongSamples sent = new LongSamples();
      final LongSamples completed = new LongSamples();

      void add(long intendedAt, long sentAt, long completedAt) {
        intended.add(intendedAt);
        sent.add(sentAt);
        completed.add(completedAt);
      }
    }
  }

  /** Growable primitive long array. */
  private static final class LongSamples {
    private long[] values = new long[1024];
    private int size;

    void add(long value) {
      if (size == values.length) {
        values = Arrays.copyOf(values, size * 2);
      }
      values[size++] = value;
    }

    long get(int index) {
      return values[index];
    }

    int size() {
      return size;
    }

    void clear() {
      size = 0;
    }

    long[] toArray() {
      return Arrays.copyOf(values, size);
    }
  }

  // ---------------------------------------------------------------------------------------------

  /** Matches issued writes to observed log events by their unique intended time. */
  private static Map<String, Object> reconcile(long[] issued, long[] observed) {
    long[] a = issued.clone();
    long[] b = observed.clone();
    Arrays.sort(a);
    Arrays.sort(b);
    long missing = 0;
    long duplicates = 0;
    long unexpected = 0;
    int i = 0;
    int j = 0;
    while (i < a.length || j < b.length) {
      if (j >= b.length || (i < a.length && a[i] < b[j])) {
        missing++;
        i++;
      } else if (i >= a.length || b[j] < a[i]) {
        unexpected++;
        j++;
      } else {
        long value = a[i++];
        j++;
        while (j < b.length && b[j] == value) {
          duplicates++;
          j++;
        }
      }
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("writesObservedAtSink", (long) b.length);
    out.put("writesMissingAtSink", missing);
    out.put("duplicateLogEvents", duplicates);
    out.put("unexpectedLogEvents", unexpected);
    return out;
  }

  /**
   * Before each runtime opens, moves the persisted heartbeat far into the past so the runtime's
   * first heartbeat check writes at once and sets its in-process cache; otherwise a recent
   * heartbeat from the previous runtime makes the new one look the row up on every loop pass
   * until the interval expires, and that phase differs from run to run.
   */
  private static void resetHeartbeatPhase() throws Exception {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      boolean exists;
      try (ResultSet rows =
          statement.executeQuery("SELECT to_regclass('dblog_meta.heartbeats') IS NOT NULL")) {
        exists = rows.next() && rows.getBoolean(1);
      }
      if (exists) {
        statement.executeUpdate(
            "UPDATE dblog_meta.heartbeats SET last_beat_at = TIMESTAMPTZ '2000-01-01 00:00:00+00'");
      }
    }
  }

  /**
   * CPU time of the PostgreSQL container from its cgroup v2 {@code cpu.stat}, in microseconds, or
   * -1 when unavailable. Each reading runs one short {@code cat} in the container, a small constant
   * that is the same for every build.
   */
  private static long sourceCpuMicros() {
    try {
      Container.ExecResult result = source.execInContainer("cat", "/sys/fs/cgroup/cpu.stat");
      if (result.getExitCode() != 0) {
        return -1;
      }
      for (String line : result.getStdout().split("\n")) {
        String[] parts = line.trim().split("\\s+");
        if (parts.length == 2 && parts[0].equals("usage_usec")) {
          return Long.parseLong(parts[1]);
        }
      }
      return -1;
    } catch (Exception unavailable) {
      return -1;
    }
  }

  private static long[] gcCountAndMillis() {
    long count = 0;
    long millis = 0;
    for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
      count += Math.max(0, bean.getCollectionCount());
      millis += Math.max(0, bean.getCollectionTime());
    }
    return new long[] {count, millis};
  }

  /** A registry whose timer maxima do not decay during a run (step of one day). */
  private static MeterRegistry newMeterRegistry() {
    SimpleConfig config =
        new SimpleConfig() {
          @Override
          public String get(String key) {
            return null;
          }

          @Override
          public Duration step() {
            return Duration.ofDays(1);
          }
        };
    return new SimpleMeterRegistry(config, Clock.SYSTEM);
  }

  private static boolean isVisibilityMeter(Meter meter) {
    return meter.getId().getName().toLowerCase(Locale.ROOT).contains("visibility");
  }

  private static String meterKey(Meter meter) {
    StringBuilder key = new StringBuilder(meter.getId().getName());
    List<Tag> tags = meter.getId().getTags();
    if (!tags.isEmpty()) {
      key.append('{');
      for (int i = 0; i < tags.size(); i++) {
        key.append(i == 0 ? "" : ",").append(tags.get(i).getKey()).append('=').append(tags.get(i).getValue());
      }
      key.append('}');
    }
    return key.toString();
  }

  /** Cumulative count and total (milliseconds for timers) of each visibility meter. */
  private static Map<String, double[]> visibilityCounters(MeterRegistry registry) {
    Map<String, double[]> out = new HashMap<>();
    for (Meter meter : registry.getMeters()) {
      if (!isVisibilityMeter(meter)) {
        continue;
      }
      if (meter instanceof Timer timer) {
        out.put(meterKey(meter), new double[] {timer.count(), timer.totalTime(TimeUnit.MILLISECONDS)});
      } else if (meter instanceof Counter counter) {
        out.put(meterKey(meter), new double[] {counter.count(), 0});
      } else if (meter instanceof DistributionSummary summary) {
        out.put(meterKey(meter), new double[] {summary.count(), summary.totalAmount()});
      }
    }
    return out;
  }

  /**
   * Visibility meters for the run: count and total are deltas since the run began; a timer's max
   * is the largest single wait since the runtime opened (warm-up included); a gauge is its value at
   * the end. {@code "absent"} when the build registers no such meter.
   */
  private static Object visibilityMeters(MeterRegistry registry, Map<String, double[]> before) {
    Map<String, Object> out = new TreeMap<>();
    for (Meter meter : registry.getMeters()) {
      if (!isVisibilityMeter(meter)) {
        continue;
      }
      String key = meterKey(meter);
      double[] start = before.getOrDefault(key, new double[] {0, 0});
      Map<String, Object> values = new LinkedHashMap<>();
      values.put("type", meter.getId().getType().name().toLowerCase(Locale.ROOT));
      if (meter instanceof Timer timer) {
        values.put("count", timer.count() - (long) start[0]);
        values.put("totalMs", round(timer.totalTime(TimeUnit.MILLISECONDS) - start[1]));
        values.put("maxMsSinceOpen", round(timer.max(TimeUnit.MILLISECONDS)));
      } else if (meter instanceof Counter counter) {
        values.put("count", round(counter.count() - start[0]));
      } else if (meter instanceof DistributionSummary summary) {
        values.put("count", summary.count() - (long) start[0]);
        values.put("total", round(summary.totalAmount() - start[1]));
        values.put("maxSinceOpen", round(summary.max()));
      } else if (meter instanceof Gauge gauge) {
        values.put("valueAtEnd", round(gauge.value()));
      } else {
        for (Measurement measurement : meter.measure()) {
          values.put(measurement.getStatistic().getTagValueRepresentation(), round(measurement.getValue()));
        }
      }
      out.put(key, values);
    }
    return out.isEmpty() ? "absent" : out;
  }

  private static void resetStatements() throws Exception {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      statement.execute("SELECT pg_stat_statements_reset()");
    }
  }

  /** Statements issued by the DBLog role since the last reset, by total execution time. */
  private static Map<String, Object> statementStats() throws Exception {
    Map<String, Object> stats = new LinkedHashMap<>();
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement();
        ResultSet rows =
            statement.executeQuery(
                "SELECT left(regexp_replace(s.query, '\\s+', ' ', 'g'), 120), s.calls, "
                    + "round(s.total_exec_time::numeric, 2), round(s.mean_exec_time::numeric, 4) "
                    + "FROM pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid "
                    + "WHERE r.rolname = '" + PostgresLiveE2eSupport.RUNTIME_USERNAME + "' "
                    + "ORDER BY s.total_exec_time DESC LIMIT 12")) {
      int rank = 0;
      while (rows.next()) {
        rank++;
        stats.put(
            "stmt" + rank,
            rows.getString(1) + " | calls=" + rows.getLong(2) + " totalMs=" + rows.getBigDecimal(3)
                + " meanMs=" + rows.getBigDecimal(4));
      }
    }
    return stats;
  }

  private static Recording startJfr(String benchmark, int repeat) throws Exception {
    if (!JFR) {
      return null;
    }
    Recording recording = new Recording(Configuration.getConfiguration("profile"));
    recording.enable("jdk.ExecutionSample").withPeriod(Duration.ofMillis(1));
    recording.enable("jdk.NativeMethodSample").withPeriod(Duration.ofMillis(1));
    recording.setName(benchmark + "-" + repeat);
    recording.start();
    return recording;
  }

  private static void stopJfr(Recording recording, String benchmark, int repeat) throws Exception {
    if (recording == null) {
      return;
    }
    recording.stop();
    recording.dump(OUT.resolve(LABEL + "-" + benchmark + "-" + repeat + ".jfr"));
    recording.close();
  }

  private static void record(
      String benchmark, int repeat, Map<String, Object> metrics, Map<String, Object> statements)
      throws Exception {
    Map<String, Object> line = new LinkedHashMap<>();
    line.put("label", LABEL);
    line.put("benchmark", benchmark);
    line.put("repeat", repeat);
    line.put("time", Instant.now().toString());
    line.put("javaVersion", System.getProperty("java.version"));
    line.put("rows", ROWS);
    line.put("chunkSize", CHUNK_SIZE);
    line.put("syncStandby", SYNC_STANDBY);
    line.put("standbyLatencyMs", STANDBY_LATENCY_MS);
    line.put("jfr", JFR);
    line.putAll(metrics);
    line.put("statements", statements);
    String json = jsonValue(line) + "\n";
    System.out.print("[perf-bench] " + json);
    Files.writeString(
        OUT.resolve("results.jsonl"), json, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
  }

  private static String jsonValue(Object value) {
    if (value instanceof Map<?, ?> map) {
      StringBuilder json = new StringBuilder("{");
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        if (json.length() > 1) {
          json.append(',');
        }
        json.append(jsonValue(String.valueOf(entry.getKey()))).append(':').append(jsonValue(entry.getValue()));
      }
      return json.append('}').toString();
    }
    if (value instanceof Double number && !Double.isFinite(number)) {
      return "null";
    }
    if (value instanceof Number || value instanceof Boolean) {
      return value.toString();
    }
    return "\"" + String.valueOf(value).replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }

  /** p50, p95, p99, max, mean and count; only the count when there are no samples. */
  private static Map<String, Object> percentiles(String prefix, long[] values, double divisor) {
    Map<String, Object> out = new LinkedHashMap<>();
    if (values.length > 0) {
      long[] sorted = values.clone();
      Arrays.sort(sorted);
      out.put(prefix + "P50", round(sorted[(int) (sorted.length * 0.50)] / divisor));
      out.put(prefix + "P95", round(sorted[Math.min(sorted.length - 1, (int) (sorted.length * 0.95))] / divisor));
      out.put(prefix + "P99", round(sorted[Math.min(sorted.length - 1, (int) (sorted.length * 0.99))] / divisor));
      out.put(prefix + "Max", round(sorted[sorted.length - 1] / divisor));
      out.put(prefix + "Mean", round(Arrays.stream(sorted).average().orElse(0) / divisor));
    }
    out.put(prefix + "Count", values.length);
    return out;
  }

  private static double perSecond(long count, long nanos) {
    return nanos <= 0 ? 0 : count / (nanos / 1e9);
  }

  private static double round(double value) {
    if (!Double.isFinite(value)) {
      return value;
    }
    return Double.parseDouble(String.format(Locale.ROOT, "%.3f", value));
  }

  private static String env(String name, String fallback) {
    return System.getenv().getOrDefault(name, fallback);
  }

  private static int freeLoopbackPort() throws Exception {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }
}
