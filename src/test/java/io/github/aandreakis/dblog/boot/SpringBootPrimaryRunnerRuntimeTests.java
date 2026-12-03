package io.github.aandreakis.dblog.boot;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.adapter.api.BoundChunkReader;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWork;
import io.github.aandreakis.dblog.adapter.api.OpenedSourceRuntime;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.SourceAdapter;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceDialect;
import io.github.aandreakis.dblog.adapter.api.SourcePreflight;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestState;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.sink.jdbc.JdbcTypedChangeEventSink;
import io.github.aandreakis.dblog.state.api.RuntimeStateStore;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.support.FakeSourceDialect;
import io.github.aandreakis.dblog.tap.Tap;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

class SpringBootPrimaryRunnerRuntimeTests {
  private static final AtomicReference<SourceAdapterRegistry> ACTIVE_REGISTRY =
      new AtomicReference<>();
  private static final AtomicReference<Thread> REGISTERED_SHUTDOWN_HOOK =
      new AtomicReference<>();

  @TempDir Path tempDir;

  @AfterEach
  void clearActiveRegistry() {
    ACTIVE_REGISTRY.set(null);
    REGISTERED_SHUTDOWN_HOOK.set(null);
  }

  @Test
  @Timeout(value = 15, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void springValidationRejectsInvalidRuntimeConfigsBeforeOpeningAnyRuntime() {
    TableSchema pgSchema = widgetsSchema("appdb", "public");
    TableSchema mysqlSchema = widgetsSchema("spring-mysql", "appdb");
    InMemoryRuntime pgRuntime = new InMemoryRuntime(pgSchema, List.of(), List.of());
    InMemoryRuntime mysqlRuntime = new InMemoryRuntime(mysqlSchema, List.of(), List.of());
    FakeSourceAdapter pgAdapter = new FakeSourceAdapter("postgres", "PostgreSQL", pgSchema, pgRuntime);
    FakeSourceAdapter mysqlAdapter = new FakeSourceAdapter("mysql", "MySQL", mysqlSchema, mysqlRuntime);
    ACTIVE_REGISTRY.set(new SourceAdapterRegistry(List.of(pgAdapter, mysqlAdapter)));

    // Omitted boot-mode defaults to runtime and must still fail Jakarta Bean Validation before boot.
    assertThatThrownBy(
            () ->
                bootSpringRuntime(
                    "--dblog.control-plane.enabled=false"))
        .hasRootCauseInstanceOf(BindValidationException.class)
        .hasStackTraceContaining("dblog.source.adapter")
        .hasStackTraceContaining("dblog.runtime.state-path");

    // Zero transaction-wait-timeout must be rejected before opening the runtime.
    assertThatThrownBy(
            () ->
                bootSpringRuntime(
                    "--dblog.boot-mode=runtime",
                    "--dblog.runtime.state-path=" + tempDir.resolve("bad-timeout-state"),
                    "--dblog.runtime.transaction-wait-timeout=0s",
                    "--dblog.sink.noop.enabled=true",
                    "--dblog.control-plane.enabled=false",
                    "--dblog.source.adapter=postgres",
                    "--dblog.source.id=pg-src",
                    "--dblog.source.tables[0]=public.widgets",
                    "--dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/appdb",
                    "--dblog.source.postgres.username=dblog"))
        .hasRootCauseInstanceOf(BindValidationException.class)
        .hasStackTraceContaining("transaction-wait-timeout");

    // max-window-duration smaller than transaction-wait-timeout must be rejected before opening runtime.
    assertThatThrownBy(
            () ->
                bootSpringRuntime(
                    "--dblog.boot-mode=runtime",
                    "--dblog.runtime.state-path=" + tempDir.resolve("bad-max-window-state"),
                    "--dblog.runtime.transaction-wait-timeout=60s",
                    "--dblog.runtime.max-window-duration=30s",
                    "--dblog.sink.noop.enabled=true",
                    "--dblog.control-plane.enabled=false",
                    "--dblog.source.adapter=postgres",
                    "--dblog.source.id=pg-src",
                    "--dblog.source.tables[0]=public.widgets",
                    "--dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/appdb",
                    "--dblog.source.postgres.username=dblog"))
        .hasRootCauseInstanceOf(BindValidationException.class)
        .hasStackTraceContaining("max-window-duration");

    // Missing explicit sink must be rejected before opening the runtime.
    assertThatThrownBy(
            () ->
                bootSpringRuntime(
                    "--dblog.boot-mode=runtime",
                    "--dblog.runtime.state-path=" + tempDir.resolve("no-sink-state"),
                    "--dblog.control-plane.enabled=false",
                    "--dblog.source.adapter=mysql",
                    "--dblog.source.id=spring-mysql",
                    "--dblog.source.tables[0]=appdb.widgets",
                    "--dblog.source.mysql.jdbc-url=jdbc:mysql://localhost:3306/appdb",
                    "--dblog.source.mysql.username=dblog"))
        .hasRootCauseInstanceOf(BindValidationException.class)
        .hasStackTraceContaining("At least one explicit output sink");

    // Invalid MySQL port and non-positive heartbeat interval must be rejected before opening runtime.
    assertThatThrownBy(
            () ->
                bootSpringRuntime(
                    "--dblog.boot-mode=runtime",
                    "--dblog.runtime.state-path=" + tempDir.resolve("bad-mysql-port-state"),
                    "--dblog.sink.noop.enabled=true",
                    "--dblog.heartbeat.interval=0s",
                    "--dblog.control-plane.enabled=false",
                    "--dblog.source.adapter=mysql",
                    "--dblog.source.id=spring-mysql",
                    "--dblog.source.tables[0]=appdb.widgets",
                    "--dblog.source.mysql.jdbc-url=jdbc:mysql://localhost:3306/appdb",
                    "--dblog.source.mysql.username=dblog",
                    "--dblog.source.mysql.port=65536"))
        .hasRootCauseInstanceOf(BindValidationException.class)
        .hasStackTraceContaining("dblog.source.mysql.port")
        .hasStackTraceContaining("dblog.heartbeat.interval");

    assertThat(pgAdapter.openCalls.get())
        .as("Spring validation must reject invalid configs before opening postgres runtime")
        .isZero();
    assertThat(mysqlAdapter.openCalls.get())
        .as("Spring validation must reject invalid configs before opening mysql runtime")
        .isZero();
  }

  @Test
  @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void realSpringBootRuntimeWiresAllTunedPropertiesMetricsWindowTimeoutAndCleanShutdown()
      throws Exception {
    Path statePath = tempDir.resolve("mysql-runtime-state");
    Path typedSinkPath = tempDir.resolve("mysql-typed-sink");
    TableId tableId = new TableId("spring-mysql", "appdb", "widgets");
    TableSchema schema = widgetsSchema("spring-mysql", "appdb");

    // Pre-enqueue a TABLE dump request in H2 so the real Spring runtime executes a full
    // watermark window, proves transaction-wait-timeout propagation on attempt 1, then retries
    // and completes the dump on attempt 2 before streaming live transactions.
    String dumpRequestId;
    try (H2RuntimeStateStore seedStore = new H2RuntimeStateStore(statePath)) {
      DumpRequest seeded = seedStore.dumpRequests().createGenerated(DumpScope.TABLE, tableId, List.of());
      dumpRequestId = seeded.requestId();
    }

    List<ImmutableRowImage> chunkRows =
        List.of(
            ImmutableRowImage.of(Map.of("id", 1L, "name", "from-chunk-1")),
            ImmutableRowImage.of(Map.of("id", 2L, "name", "from-chunk-2")));
    List<TestTransaction> liveTxs =
        List.of(
            liveInsertTx(tableId, "tx-1", 10L, "live-10"),
            liveInsertTx(tableId, "tx-2", 11L, "live-11"),
            liveInsertTx(tableId, "tx-3", 12L, "live-12"));

    InMemoryRuntime fakeRuntime = new InMemoryRuntime(schema, chunkRows, liveTxs);
    fakeRuntime.failFirstWindowByStalling = true;
    FakeSourceAdapter mysqlAdapter =
        new FakeSourceAdapter("mysql", "MySQL", schema, fakeRuntime);
    ACTIVE_REGISTRY.set(new SourceAdapterRegistry(List.of(mysqlAdapter)));

    AtomicReference<Throwable> bootFailure = new AtomicReference<>();
    AtomicInteger exitCode = new AtomicInteger(-1);
    Thread runnerThread =
        new Thread(
            () -> {
              try {
                ConfigurableApplicationContext context =
                    bootSpringRuntime(
                        "--dblog.boot-mode=runtime",
                        "--dblog.runtime.state-path=" + statePath,
                        "--dblog.runtime.transaction-wait-timeout=PT0.15S",
                        "--dblog.runtime.max-window-duration=PT2S",
                        "--dblog.runtime.max-consecutive-window-timeouts=4",
                        "--dblog.chunk.size=5",
                        "--dblog.checkpoint.max-events=2",
                        "--dblog.checkpoint.max-interval=PT10M",
                        "--dblog.heartbeat.interval=PT13S",
                        "--dblog.observability.metrics-enabled=true",
                        "--dblog.control-plane.enabled=false",
                        "--dblog.sink.typed-h2.path=" + typedSinkPath,
                        "--dblog.source.adapter=mysql",
                        "--dblog.source.id=spring-mysql",
                        "--dblog.source.tables[0]=appdb.widgets",
                        "--dblog.source.mysql.jdbc-url=jdbc:mysql://primary-jdbc:3306/appdb",
                        "--dblog.source.mysql.username=dblog",
                        "--dblog.source.mysql.password=dblog",
                        "--dblog.source.mysql.hostname=binlog-tunnel.internal",
                        "--dblog.source.mysql.port=23306");
                Thread.interrupted();
                exitCode.set(SpringApplication.exit(context));
              } catch (Throwable failure) {
                bootFailure.set(failure);
              }
            },
            "spring-boot-runtime-mysql-test");
    runnerThread.start();
    List<String> acksBeforeShutdown;
    try {
      assertThat(fakeRuntime.allLiveDrainedLatch.await(10, TimeUnit.SECONDS))
          .as("Spring runtime loop must complete dump window retry and drain all 3 live transactions")
          .isTrue();

      // Capture acknowledgments observed before shutdown to prove max-events=2 flushed tx-2 early.
      acksBeforeShutdown = List.copyOf(fakeRuntime.acknowledgedTxIds);
      assertThat(REGISTERED_SHUTDOWN_HOOK.get())
          .as("NextPrimaryRuntimeSupport must register its shutdown hook before entering the loop")
          .isNotNull();
      triggerShutdownAndJoin(runnerThread);
    } finally {
      if (runnerThread.isAlive()) {
        triggerShutdownAndJoin(runnerThread);
      }
    }

    assertThat(runnerThread.isAlive())
        .as("Spring runtime thread must exit promptly on clean shutdown")
        .isFalse();
    assertThat(REGISTERED_SHUTDOWN_HOOK.get())
        .as("clean shutdown must unregister the runtime shutdown hook")
        .isNull();
    assertThat(bootFailure.get()).isNull();
    assertThat(exitCode.get()).isZero();

    // Verify source config binding propagated mysql.hostname and mysql.port through Spring.
    RelationalSourceConfig capturedConfig = mysqlAdapter.lastOpenedConfig.get();
    assertThat(capturedConfig).isNotNull();
    assertThat(capturedConfig.options())
        .containsEntry("mysql.hostname", "binlog-tunnel.internal")
        .containsEntry("mysql.port", "23306");

    // Verify tuned transaction-wait-timeout (150ms) governed attempt 1 (not hardcoded 30s).
    long firstWindowElapsedMillis = fakeRuntime.firstWindowWaitNanos.get() / 1_000_000L;
    assertThat(firstWindowElapsedMillis)
        .as("first stalled window must time out near configured PT0.15S, not 30s")
        .isBetween(100L, 1600L);
    assertThat(fakeRuntime.windowAttempts.get()).isEqualTo(2);

    // Verify tuned heartbeat.interval=PT13S propagated into runtime.emitHeartbeatIfDue.
    assertThat(fakeRuntime.seenHeartbeatInterval.get()).isEqualTo(Duration.ofSeconds(13));

    // Verify tuned checkpoint.max-events=2 flushed tx-2 before shutdown, and shutdown flushed tx-3.
    assertThat(acksBeforeShutdown)
        .as("dblog.checkpoint.max-events=2 must acknowledge tx-2 before shutdown")
        .contains("tx-2");
    assertThat(fakeRuntime.acknowledgedTxIds)
        .as("clean shutdown forceFlush must acknowledge buffered final tx-3")
        .contains("tx-2", "tx-3");
    assertThat(fakeRuntime.closed.get())
        .as("clean shutdown must close the opened source runtime")
        .isTrue();

    // Verify ObservabilityRuntimeLoopObserver recorded real metrics on the runtime MeterRegistry.
    MeterRegistry registry = fakeRuntime.boundMeterRegistry.get();
    assertThat(registry)
        .as("MeterBinder on fake runtime must capture NextPrimaryRuntimeSupport's MeterRegistry")
        .isNotNull();
    Counter txProcessed = registry.find("dblog.transactions.processed").counter();
    Counter eventsProcessed = registry.find("dblog.events.processed").counter();
    Counter cpBatched =
        registry.find("dblog.checkpoint.advanced").tag("reason", "batched-threshold").counter();
    Counter cpShutdown =
        registry.find("dblog.checkpoint.advanced").tag("reason", "shutdown").counter();
    Counter requestBatches =
        registry.find("dblog.request.batches").tag("scope", "TABLE").counter();
    Counter dumpChunks = registry.find("dblog.dump.chunks.completed.total").counter();
    Counter dumpSelectRows =
        registry.find("dblog.dump.rows.emitted.total").tag("origin", "SELECT").counter();
    Counter streamingSinkEvents =
        registry
            .find("dblog.sink.events")
            .tag("stage", "runtime-streaming")
            .tag("outcome", "success")
            .counter();
    Counter requestBatchSinkEvents =
        registry
            .find("dblog.sink.events")
            .tag("stage", "request-batch")
            .tag("outcome", "success")
            .counter();
    Timer streamingSinkTimer =
        registry
            .find("dblog.sink.append.seconds")
            .tag("stage", "runtime-streaming")
            .tag("outcome", "success")
            .timer();
    Timer requestBatchSinkTimer =
        registry
            .find("dblog.sink.append.seconds")
            .tag("stage", "request-batch")
            .tag("outcome", "success")
            .timer();
    Gauge pendingRequests = registry.find("dblog.pending.requests").gauge();

    assertThat(txProcessed).isNotNull();
    assertThat(txProcessed.count()).isGreaterThanOrEqualTo(3.0d);
    assertThat(eventsProcessed).isNotNull();
    assertThat(eventsProcessed.count()).isGreaterThanOrEqualTo(3.0d);
    assertThat(cpBatched).isNotNull();
    assertThat(cpBatched.count()).isGreaterThanOrEqualTo(1.0d);
    assertThat(cpShutdown).isNotNull();
    assertThat(cpShutdown.count()).isGreaterThanOrEqualTo(1.0d);
    assertThat(requestBatches).isNotNull();
    assertThat(requestBatches.count()).isEqualTo(1.0d);
    assertThat(dumpChunks).isNotNull();
    assertThat(dumpChunks.count()).isEqualTo(1.0d);
    assertThat(dumpSelectRows).isNotNull();
    assertThat(dumpSelectRows.count()).isEqualTo(2.0d);
    assertThat(streamingSinkEvents).isNotNull();
    assertThat(streamingSinkEvents.count()).isEqualTo(3.0d);
    assertThat(requestBatchSinkEvents).isNotNull();
    assertThat(requestBatchSinkEvents.count()).isEqualTo(2.0d);
    assertThat(streamingSinkTimer).isNotNull();
    assertThat(streamingSinkTimer.count()).isEqualTo(3L);
    assertThat(requestBatchSinkTimer).isNotNull();
    assertThat(requestBatchSinkTimer.count()).isEqualTo(1L);
    assertThat(pendingRequests).isNotNull();
    assertThat(pendingRequests.value()).isEqualTo(0.0d);

    // Verify clean shutdown flushed and released both H2 state store and typed-H2 sink cleanly.
    try (H2RuntimeStateStore verifyState = new H2RuntimeStateStore(statePath)) {
      assertThat(verifyState.dumpRequests().loadStatus(dumpRequestId).orElseThrow().state())
          .isEqualTo(DumpRequestState.COMPLETED);
    }
    try (JdbcTypedChangeEventSink verifySink = JdbcTypedChangeEventSink.forH2(typedSinkPath)) {
      verifySink.validateCapturedSchemas(List.of(schema));
      assertThat(verifySink.countRows(tableId)).isEqualTo(5L);
      assertThat(
              verifySink
                  .loadCurrentRow(tableId, ImmutableRowImage.of(Map.of("id", 1L)))
                  .orElseThrow())
          .containsEntry("name", "from-chunk-1");
      assertThat(
              verifySink
                  .loadCurrentRow(tableId, ImmutableRowImage.of(Map.of("id", 12L)))
                  .orElseThrow())
          .containsEntry("name", "live-12");
    }
  }

  @Test
  @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void omittedBootModeDefaultsToRuntimeAndPublishesAndCleansUpControlPlanePortFile()
      throws Exception {
    Path statePath = tempDir.resolve("pg-default-mode-state");
    Path typedSinkPath = tempDir.resolve("pg-default-mode-sink");
    Path portFile = tempDir.resolve("control-plane.port");
    TableId tableId = new TableId("appdb", "public", "widgets");
    TableSchema schema = widgetsSchema("appdb", "public");

    InMemoryRuntime fakeRuntime =
        new InMemoryRuntime(
            schema,
            List.of(),
            List.of(liveInsertTx(tableId, "pg-tx-1", 101L, "default-runtime-row")));
    FakeSourceAdapter pgAdapter =
        new FakeSourceAdapter("postgres", "PostgreSQL", schema, fakeRuntime);
    ACTIVE_REGISTRY.set(new SourceAdapterRegistry(List.of(pgAdapter)));

    AtomicReference<Throwable> bootFailure = new AtomicReference<>();
    AtomicInteger exitCode = new AtomicInteger(-1);
    Thread runnerThread =
        new Thread(
            () -> {
              try {
                // Deliberately omit --dblog.boot-mode so SpringBootPrimaryRunner defaults to RUNTIME.
                ConfigurableApplicationContext context =
                    bootSpringRuntime(
                        "--dblog.runtime.state-path=" + statePath,
                        "--dblog.checkpoint.max-events=1",
                        "--dblog.checkpoint.max-interval=PT1S",
                        "--dblog.heartbeat.interval=PT7S",
                        "--dblog.observability.metrics-enabled=true",
                        "--dblog.control-plane.enabled=true",
                        "--dblog.control-plane.host=127.0.0.1",
                        "--dblog.control-plane.port=0",
                        "--dblog.control-plane.port-file=" + portFile,
                        "--dblog.sink.typed-h2.path=" + typedSinkPath,
                        "--dblog.source.adapter=postgres",
                        "--dblog.source.id=pg-default-src",
                        "--dblog.source.tables[0]=public.widgets",
                        "--dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/appdb",
                        "--dblog.source.postgres.username=dblog",
                        "--dblog.source.postgres.password=dblog");
                Thread.interrupted();
                exitCode.set(SpringApplication.exit(context));
              } catch (Throwable failure) {
                bootFailure.set(failure);
              }
            },
            "spring-boot-runtime-default-mode-test");
    runnerThread.start();
    try {
      assertThat(fakeRuntime.allLiveDrainedLatch.await(10, TimeUnit.SECONDS))
          .as("omitted boot-mode must default to runtime and drain streaming transactions")
          .isTrue();

      // Control plane with port=0 binds an ephemeral port and publishes portFile without requiring
      // a loopback TCP client connect() call in sandboxed test runs.
      int publishedPort = awaitPositivePort(portFile, Duration.ofSeconds(5));
      assertThat(publishedPort).isBetween(1, 65535);
      assertThat(REGISTERED_SHUTDOWN_HOOK.get()).isNotNull();
      triggerShutdownAndJoin(runnerThread);
    } finally {
      if (runnerThread.isAlive()) {
        triggerShutdownAndJoin(runnerThread);
      }
    }

    assertThat(runnerThread.isAlive()).isFalse();
    assertThat(REGISTERED_SHUTDOWN_HOOK.get()).isNull();
    assertThat(bootFailure.get()).isNull();
    assertThat(exitCode.get()).isZero();
    assertThat(Files.exists(portFile))
        .as("clean shutdown must delete the published control-plane port file")
        .isFalse();
    assertThat(fakeRuntime.seenHeartbeatInterval.get()).isEqualTo(Duration.ofSeconds(7));
    assertThat(fakeRuntime.acknowledgedTxIds).contains("pg-tx-1");
    assertThat(fakeRuntime.closed.get()).isTrue();

    try (JdbcTypedChangeEventSink verifySink = JdbcTypedChangeEventSink.forH2(typedSinkPath)) {
      verifySink.validateCapturedSchemas(List.of(schema));
      assertThat(
              verifySink
                  .loadCurrentRow(tableId, ImmutableRowImage.of(Map.of("id", 101L)))
                  .orElseThrow())
          .containsEntry("name", "default-runtime-row");
    }
  }

  @Test
  @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void tunedCheckpointMaxIntervalFlushesBufferedTransactionBeforeShutdown() throws Exception {
    Path statePath = tempDir.resolve("interval-flush-state");
    Path typedSinkPath = tempDir.resolve("interval-flush-sink");
    TableId tableId = new TableId("appdb", "public", "widgets");
    TableSchema schema = widgetsSchema("appdb", "public");

    InMemoryRuntime fakeRuntime =
        new InMemoryRuntime(
            schema,
            List.of(),
            List.of(liveInsertTx(tableId, "interval-tx-1", 55L, "interval-row")));
    FakeSourceAdapter pgAdapter =
        new FakeSourceAdapter("postgres", "PostgreSQL", schema, fakeRuntime);
    ACTIVE_REGISTRY.set(new SourceAdapterRegistry(List.of(pgAdapter)));

    AtomicReference<Throwable> bootFailure = new AtomicReference<>();
    AtomicInteger exitCode = new AtomicInteger(-1);
    Thread runnerThread =
        new Thread(
            () -> {
              try {
                // High max-events (1000) + short max-interval (50ms) proves max-interval
                // actually triggers batched-time checkpoint flush rather than default 5s.
                ConfigurableApplicationContext context =
                    bootSpringRuntime(
                        "--dblog.boot-mode=runtime",
                        "--dblog.runtime.state-path=" + statePath,
                        "--dblog.checkpoint.max-events=1000",
                        "--dblog.checkpoint.max-interval=PT0.05S",
                        "--dblog.heartbeat.interval=PT15S",
                        "--dblog.observability.metrics-enabled=true",
                        "--dblog.control-plane.enabled=false",
                        "--dblog.sink.typed-h2.path=" + typedSinkPath,
                        "--dblog.source.adapter=postgres",
                        "--dblog.source.id=pg-interval-src",
                        "--dblog.source.tables[0]=public.widgets",
                        "--dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/appdb",
                        "--dblog.source.postgres.username=dblog",
                        "--dblog.source.postgres.password=dblog");
                Thread.interrupted();
                exitCode.set(SpringApplication.exit(context));
              } catch (Throwable failure) {
                bootFailure.set(failure);
              }
            },
            "spring-boot-runtime-interval-test");
    runnerThread.start();
    List<String> acksBeforeShutdown;
    try {
      assertThat(fakeRuntime.allLiveDrainedLatch.await(10, TimeUnit.SECONDS))
          .as("Spring runtime must boot and buffer interval-tx-1 before checking interval flush")
          .isTrue();

      long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
      while (!fakeRuntime.acknowledgedTxIds.contains("interval-tx-1")
          && System.nanoTime() < deadline) {
        Thread.sleep(10L);
      }
      acksBeforeShutdown = List.copyOf(fakeRuntime.acknowledgedTxIds);

      assertThat(REGISTERED_SHUTDOWN_HOOK.get()).isNotNull();
      triggerShutdownAndJoin(runnerThread);
    } finally {
      if (runnerThread.isAlive()) {
        triggerShutdownAndJoin(runnerThread);
      }
    }

    assertThat(runnerThread.isAlive()).isFalse();
    assertThat(REGISTERED_SHUTDOWN_HOOK.get()).isNull();
    assertThat(bootFailure.get()).isNull();
    assertThat(exitCode.get()).isZero();
    assertThat(acksBeforeShutdown)
        .as("dblog.checkpoint.max-interval=PT0.05S must acknowledge buffered tx well under 5s default")
        .contains("interval-tx-1");
    MeterRegistry registry = fakeRuntime.boundMeterRegistry.get();
    assertThat(registry).isNotNull();
    Counter batchedTimeCounter =
        registry.find("dblog.checkpoint.advanced").tag("reason", "batched-time").counter();
    assertThat(batchedTimeCounter).isNotNull();
    assertThat(batchedTimeCounter.count()).isGreaterThanOrEqualTo(1.0d);
  }

  private static ConfigurableApplicationContext bootSpringRuntime(String... args) {
    SpringApplication application =
        new SpringApplication(DbLogImplApplication.class, TestAdapterOverrideConfiguration.class);
    application.setBannerMode(Banner.Mode.OFF);
    application.setWebApplicationType(WebApplicationType.NONE);
    application.setRegisterShutdownHook(false);
    application.setDefaultProperties(
        Map.of(
            "spring.main.allow-bean-definition-overriding", "true",
            "logging.level.org.springframework", "WARN"));
    return application.run(args);
  }

  private static int awaitPositivePort(Path portFile, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      if (Files.isRegularFile(portFile)) {
        String content = Files.readString(portFile).trim();
        if (!content.isEmpty()) {
          return Integer.parseInt(content);
        }
      }
      Thread.sleep(10L);
    }
    throw new AssertionError("Timed out waiting for control-plane port file: " + portFile);
  }

  private static TableSchema widgetsSchema(String databaseName, String schemaName) {
    return TableSchema.create(
        new TableId(databaseName, schemaName, "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(64)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-04-10T00:00:00Z"));
  }

  private static TestTransaction liveInsertTx(TableId tableId, String txId, long id, String name) {
    ChangeEvent event =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", id),
            null,
            Map.of("id", id, "name", name),
            new OpaqueSourcePosition("pos:" + txId),
            txId,
            null);
    return new TestTransaction(txId, new OpaqueSourcePosition("pos:" + txId), List.of(event));
  }

  private static TestTransaction watermarkTx(
      String databaseName, String runId, String txId, String token) {
    ChangeEvent watermark =
        new ChangeEvent(
            WatermarkMetadata.tableIdFor(databaseName),
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(
                Map.of(
                    WatermarkMetadata.RUN_ID_COLUMN, runId,
                    WatermarkMetadata.TOKEN_COLUMN, token)),
            new OpaqueSourcePosition("wm:" + token),
            txId,
            null);
    return new TestTransaction(txId, new OpaqueSourcePosition("wm:" + token), List.of(watermark));
  }

  private static void triggerShutdownAndJoin(Thread runnerThread) throws InterruptedException {
    Thread hook = REGISTERED_SHUTDOWN_HOOK.get();
    if (hook != null) {
      hook.run();
    } else {
      runnerThread.interrupt();
    }
    runnerThread.join(5_000);
    if (runnerThread.isAlive()) {
      runnerThread.interrupt();
      runnerThread.join(5_000);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class TestAdapterOverrideConfiguration {
    @Bean
    @Primary
    SourceAdapterRegistry sourceAdapterRegistry() {
      SourceAdapterRegistry registry = ACTIVE_REGISTRY.get();
      if (registry == null) {
        throw new IllegalStateException("ACTIVE_REGISTRY was not configured for test");
      }
      return registry;
    }

    @Bean
    @Primary
    NextPrimaryRuntimeSupport nextPrimaryRuntimeSupport(
        SourceAdapterRegistry adapterRegistry, Tap tap) {
      return new NextPrimaryRuntimeSupport(
          adapterRegistry,
          System.out,
          tap,
          REGISTERED_SHUTDOWN_HOOK::set,
          hook -> REGISTERED_SHUTDOWN_HOOK.compareAndSet(hook, null));
    }
  }

  private record TestTransaction(
      String transactionId, SourcePosition checkpointPosition, List<ChangeEvent> events)
      implements SourceTransaction<SourcePosition> {
    @Override
    public Instant commitTimestamp() {
      return Instant.parse("2026-04-10T00:00:00Z");
    }
  }

  private static final class InMemoryRuntime
      implements WatermarkWindowRuntime<TestTransaction>, MeterBinder {
    private final TableSchema schema;
    private final List<ImmutableRowImage> chunkRows;
    private final Deque<TestTransaction> windowQueue = new ArrayDeque<>();
    private final Deque<TestTransaction> liveQueue;
    private final List<String> acknowledgedTxIds =
        Collections.synchronizedList(new ArrayList<>());
    private final AtomicReference<Duration> seenHeartbeatInterval = new AtomicReference<>();
    private final AtomicReference<MeterRegistry> boundMeterRegistry = new AtomicReference<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicInteger windowAttempts = new AtomicInteger(0);
    private final AtomicLong firstWindowWaitNanos = new AtomicLong(0L);
    private final CountDownLatch allLiveDrainedLatch = new CountDownLatch(1);
    private volatile boolean failFirstWindowByStalling;
    private volatile boolean windowActive;
    private volatile long firstWindowStartedAtNanos;
    private volatile int emptyPollsAfterAllDrained;

    private InMemoryRuntime(
        TableSchema schema, List<ImmutableRowImage> chunkRows, List<TestTransaction> liveTxs) {
      this.schema = schema;
      this.chunkRows = List.copyOf(chunkRows);
      this.liveQueue = new ArrayDeque<>(liveTxs);
    }

    @Override
    public void bindTo(MeterRegistry registry) {
      boundMeterRegistry.set(registry);
    }

    @Override
    public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work)
        throws SQLException {
      return work.execute(boundReader(reader));
    }

    @Override
    public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
        TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work)
        throws SQLException {
      int attempt = windowAttempts.incrementAndGet();
      WatermarkWindow window =
          new WatermarkWindow(
              new WatermarkToken("lw-" + attempt), new WatermarkToken("hw-" + attempt));
      T value = work.execute(boundReader(reader), window);
      windowActive = true;
      if (attempt == 1 && failFirstWindowByStalling) {
        firstWindowStartedAtNanos = System.nanoTime();
      } else {
        if (firstWindowStartedAtNanos != 0L && firstWindowWaitNanos.get() == 0L) {
          firstWindowWaitNanos.compareAndSet(0L, System.nanoTime() - firstWindowStartedAtNanos);
        }
        windowQueue.addLast(
            watermarkTx(
                schema.tableId().databaseName(),
                currentRunId(),
                "wm-lw-" + attempt,
                window.low().value()));
        windowQueue.addLast(
            watermarkTx(
                schema.tableId().databaseName(),
                currentRunId(),
                "wm-hw-" + attempt,
                window.high().value()));
      }
      return new WatermarkWindowResult<>(value, window);
    }

    @Override
    public Optional<TestTransaction> readPendingTransaction() {
      if (windowActive) {
        TestTransaction wmTx = windowQueue.pollFirst();
        if (wmTx != null) {
          if (windowQueue.isEmpty()) {
            windowActive = false;
          }
          return Optional.of(wmTx);
        }
        if (failFirstWindowByStalling && windowAttempts.get() == 1) {
          return Optional.empty();
        }
        windowActive = false;
      }
      TestTransaction next = liveQueue.pollFirst();
      if (next != null) {
        return Optional.of(next);
      }
      emptyPollsAfterAllDrained++;
      if (emptyPollsAfterAllDrained >= 2) {
        allLiveDrainedLatch.countDown();
      }
      return Optional.empty();
    }

    @Override
    public void acknowledge(TestTransaction transaction) {
      acknowledgedTxIds.add(transaction.transactionId());
    }

    @Override
    public boolean emitHeartbeatIfDue(Instant heartbeatTime, Duration minimumInterval) {
      seenHeartbeatInterval.compareAndSet(null, minimumInterval);
      return false;
    }

    @Override
    public List<TableSchema> currentCapturedSchemas() {
      return List.of(schema);
    }

    @Override
    public String currentRunId() {
      return "spring-runtime-run-1";
    }

    @Override
    public void close() {
      closed.set(true);
    }

    private BoundChunkReader boundReader(SourceChunkReader reader) {
      return new BoundChunkReader() {
        @Override
        public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(TableSchema s)
            throws SQLException {
          return reader.tableScanUpperBoundPrimaryKeyTuple(null, s);
        }

        @Override
        public Optional<Chunk> nextTableChunk(
            String jobId,
            TableSchema s,
            PrimaryKeyTuple startAfterPrimaryKey,
            PrimaryKeyTuple stopAtPrimaryKey,
            int chunkSize)
            throws SQLException {
          return reader.nextTableChunk(
              null, jobId, s, startAfterPrimaryKey, stopAtPrimaryKey, chunkSize);
        }

        @Override
        public Optional<Chunk> targetedPrimaryKeyTuples(
            String jobId, TableSchema s, List<PrimaryKeyTuple> requestedPrimaryKeys)
            throws SQLException {
          return reader.targetedPrimaryKeyTuples(null, jobId, s, requestedPrimaryKeys);
        }
      };
    }

    private SourceChunkReader chunkReader() {
      return new SourceChunkReader() {
        @Override
        public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(
            Connection connection, TableSchema s) {
          if (chunkRows.isEmpty()) {
            return Optional.empty();
          }
          return Optional.of(s.primaryKeyTupleFor(chunkRows.getLast()));
        }

        @Override
        public Optional<Chunk> nextTableChunk(
            Connection connection,
            String jobId,
            TableSchema s,
            PrimaryKeyTuple startAfterPrimaryKey,
            PrimaryKeyTuple stopAtPrimaryKey,
            int chunkSize) {
          if (chunkRows.isEmpty() || startAfterPrimaryKey != null) {
            return Optional.empty();
          }
          PrimaryKeyTuple lastPk = s.primaryKeyTupleFor(chunkRows.getLast());
          return Optional.of(
              new Chunk(
                  jobId,
                  s.tableId().displayName(),
                  s,
                  startAfterPrimaryKey,
                  chunkRows,
                  null,
                  lastPk,
                  true));
        }

        @Override
        public Optional<Chunk> targetedPrimaryKeyTuples(
            Connection connection,
            String jobId,
            TableSchema s,
            List<PrimaryKeyTuple> requestedPrimaryKeys) {
          return Optional.empty();
        }
      };
    }
  }

  private static final class FakeSourceAdapter implements SourceAdapter {
    private final String key;
    private final String displayName;
    private final TableSchema schema;
    private final InMemoryRuntime runtime;
    private final AtomicInteger openCalls = new AtomicInteger();
    private final AtomicReference<RelationalSourceConfig> lastOpenedConfig =
        new AtomicReference<>();

    private FakeSourceAdapter(
        String key, String displayName, TableSchema schema, InMemoryRuntime runtime) {
      this.key = key;
      this.displayName = displayName;
      this.schema = schema;
      this.runtime = runtime;
    }

    @Override
    public String key() {
      return key;
    }

    @Override
    public String displayName() {
      return displayName;
    }

    @Override
    public SourceDialect dialect() {
      return FakeSourceDialect.INSTANCE;
    }

    @Override
    public void validateSourceConfig(RelationalSourceConfig config) {}

    @Override
    public SourcePreflight preflight() {
      return (c, s) -> {};
    }

    @Override
    public List<TableSchema> inspectSchemas(RelationalSourceConfig config) {
      return List.of(schema);
    }

    @Override
    public OpenedSourceRuntime<? extends SourceTransaction<?>> openRuntime(
        RelationalSourceConfig config,
        RuntimeStateStore stateStore,
        List<TableSchema> contractSchemas) {
      openCalls.incrementAndGet();
      lastOpenedConfig.set(config);
      return new OpenedSourceRuntime<>(runtime, runtime.chunkReader(), null);
    }
  }
}
