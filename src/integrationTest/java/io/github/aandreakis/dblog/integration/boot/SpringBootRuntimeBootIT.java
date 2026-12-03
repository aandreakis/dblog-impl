package io.github.aandreakis.dblog.integration.boot;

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
import io.github.aandreakis.dblog.boot.DbLogImplApplication;
import io.github.aandreakis.dblog.boot.SourceAdapterRegistry;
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
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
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
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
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

/**
 * End-to-end integration test booting the real {@link DbLogImplApplication} Spring Boot
 * context in {@code runtime} mode from outside the {@code boot} package, using only public APIs.
 */
@Tag("integration-core")
class SpringBootRuntimeBootIT {
  private static final AtomicReference<SourceAdapterRegistry> ACTIVE_REGISTRY =
      new AtomicReference<>();

  @TempDir Path tempDir;

  @AfterEach
  void clearActiveRegistry() {
    ACTIVE_REGISTRY.set(null);
  }

  @Test
  @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void bootsRealSpringApplicationInRuntimeModeWithReconciliationMetricsAndShutdownFlush()
      throws Exception {
    Path statePath = tempDir.resolve("it-runtime-state");
    Path typedSinkPath = tempDir.resolve("it-typed-sink");
    Path portFile = tempDir.resolve("it-control-plane.port");
    TableId tableId = new TableId("it-mysql-source", "appdb", "widgets");
    TableSchema schema = widgetsSchema("it-mysql-source", "appdb");

    String requestId;
    try (H2RuntimeStateStore seedStore = new H2RuntimeStateStore(statePath)) {
      DumpRequest seeded =
          seedStore.dumpRequests().createGenerated(DumpScope.TABLE, tableId, List.of());
      requestId = seeded.requestId();
    }

    // Chunk holds id=1 (collides in-window with LOG update!) and id=2 (survives SELECT emission).
    List<ImmutableRowImage> chunkRows =
        List.of(
            ImmutableRowImage.of(Map.of("id", 1L, "name", "stale-snapshot-1")),
            ImmutableRowImage.of(Map.of("id", 2L, "name", "surviving-snapshot-2")));
    TestTransaction inWindowCollisionTx =
        liveUpdateTx(tableId, "tx-in-window-1", 1L, "stale-snapshot-1", "live-winner-1");
    List<TestTransaction> postDumpTxs =
        List.of(
            liveInsertTx(tableId, "tx-post-1", 3L, "live-3"),
            liveInsertTx(tableId, "tx-post-2", 4L, "live-4"),
            liveInsertTx(tableId, "tx-post-3", 5L, "live-5"));

    IntegrationRuntime fakeRuntime =
        new IntegrationRuntime(schema, chunkRows, inWindowCollisionTx, postDumpTxs);
    IntegrationAdapter adapter = new IntegrationAdapter("mysql", "MySQL", schema, fakeRuntime);
    ACTIVE_REGISTRY.set(new SourceAdapterRegistry(List.of(adapter)));

    AtomicReference<Throwable> bootFailure = new AtomicReference<>();
    AtomicInteger exitCode = new AtomicInteger(-1);
    Thread runnerThread =
        new Thread(
            () -> {
              try {
                ConfigurableApplicationContext context =
                    bootSpringApplication(
                        "--dblog.boot-mode=runtime",
                        "--dblog.runtime.state-path=" + statePath,
                        "--dblog.runtime.transaction-wait-timeout=PT5S",
                        "--dblog.chunk.size=10",
                        "--dblog.checkpoint.max-events=2",
                        "--dblog.checkpoint.max-interval=PT1M",
                        "--dblog.heartbeat.interval=PT11S",
                        "--dblog.observability.metrics-enabled=true",
                        "--dblog.control-plane.enabled=true",
                        "--dblog.control-plane.host=127.0.0.1",
                        "--dblog.control-plane.port=0",
                        "--dblog.control-plane.port-file=" + portFile,
                        "--dblog.sink.typed-h2.path=" + typedSinkPath,
                        "--dblog.source.adapter=mysql",
                        "--dblog.source.id=it-mysql-source",
                        "--dblog.source.tables[0]=appdb.widgets",
                        "--dblog.source.mysql.jdbc-url=jdbc:mysql://source-primary:3306/appdb",
                        "--dblog.source.mysql.username=dblog",
                        "--dblog.source.mysql.password=dblog",
                        "--dblog.source.mysql.hostname=binlog-proxy.internal",
                        "--dblog.source.mysql.port=13306");
                Thread.interrupted();
                exitCode.set(SpringApplication.exit(context));
              } catch (Throwable failure) {
                bootFailure.set(failure);
              }
            },
            "spring-boot-it-runtime-thread");
    runnerThread.start();
    List<String> acksBeforeStop;
    try {
      assertThat(fakeRuntime.drainedLatch.await(10, TimeUnit.SECONDS))
          .as("integration runtime must finish dump reconciliation and drain streaming events")
          .isTrue();

      int boundPort = awaitPortFile(portFile, Duration.ofSeconds(5));
      assertThat(boundPort).isBetween(1, 65535);
      acksBeforeStop = List.copyOf(fakeRuntime.acknowledgedTxIds);

      requestCooperativeStopAndJoin(fakeRuntime, runnerThread);
    } finally {
      if (runnerThread.isAlive()) {
        requestCooperativeStopAndJoin(fakeRuntime, runnerThread);
      }
    }

    assertThat(runnerThread.isAlive()).isFalse();
    assertThat(bootFailure.get()).isNull();
    assertThat(exitCode.get()).isZero();
    assertThat(Files.exists(portFile)).isFalse();
    assertThat(fakeRuntime.closed.get()).isTrue();

    // Propagated Spring properties.
    assertThat(adapter.lastConfig.get().options())
        .containsEntry("mysql.hostname", "binlog-proxy.internal")
        .containsEntry("mysql.port", "13306");
    assertThat(fakeRuntime.seenHeartbeatInterval.get()).isEqualTo(Duration.ofSeconds(11));
    assertThat(acksBeforeStop).contains("tx-post-2");
    assertThat(fakeRuntime.acknowledgedTxIds).contains("tx-post-2", "tx-post-3");

    // ObservabilityRuntimeLoopObserver counters recorded during runtime mode.
    MeterRegistry registry = fakeRuntime.boundRegistry.get();
    assertThat(registry).isNotNull();
    Counter txCounter =
        registry.find("dblog.transactions.processed").tag("stage", "runtime-streaming").counter();
    Counter inWindowTxCounter =
        registry.find("dblog.transactions.processed").tag("stage", "request-batch").counter();
    Counter batchCounter = registry.find("dblog.request.batches").tag("scope", "TABLE").counter();
    Counter selectRows =
        registry.find("dblog.dump.rows.emitted.total").tag("origin", "SELECT").counter();
    Counter logRows =
        registry.find("dblog.dump.rows.emitted.total").tag("origin", "LOG").counter();
    assertThat(txCounter).isNotNull();
    assertThat(txCounter.count()).isGreaterThanOrEqualTo(3.0d);
    assertThat(inWindowTxCounter).isNotNull();
    assertThat(inWindowTxCounter.count()).isEqualTo(1.0d);
    assertThat(batchCounter).isNotNull();
    assertThat(batchCounter.count()).isEqualTo(1.0d);
    assertThat(selectRows).isNotNull();
    assertThat(selectRows.count())
        .as("only surviving row id=2 is emitted from SELECT; id=1 was evicted by in-window LOG")
        .isEqualTo(1.0d);
    assertThat(logRows).isNotNull();
    assertThat(logRows.count()).isEqualTo(1.0d);

    // Durable H2 state store + typed-H2 sink convergence after clean shutdown.
    try (H2RuntimeStateStore verifyState = new H2RuntimeStateStore(statePath)) {
      assertThat(verifyState.dumpRequests().loadStatus(requestId).orElseThrow().state())
          .isEqualTo(DumpRequestState.COMPLETED);
    }
    try (JdbcTypedChangeEventSink verifySink = JdbcTypedChangeEventSink.forH2(typedSinkPath)) {
      verifySink.validateCapturedSchemas(List.of(schema));
      assertThat(verifySink.countRows(tableId)).isEqualTo(5L);
      assertThat(
              verifySink
                  .loadCurrentRow(tableId, ImmutableRowImage.of(Map.of("id", 1L)))
                  .orElseThrow())
          .as("in-window LOG update must win over stale SELECT snapshot row")
          .containsEntry("name", "live-winner-1");
      assertThat(
              verifySink
                  .loadCurrentRow(tableId, ImmutableRowImage.of(Map.of("id", 2L)))
                  .orElseThrow())
          .containsEntry("name", "surviving-snapshot-2");
      assertThat(
              verifySink
                  .loadCurrentRow(tableId, ImmutableRowImage.of(Map.of("id", 5L)))
                  .orElseThrow())
          .containsEntry("name", "live-5");
    }
  }

  @Test
  @Timeout(value = 15, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void rejectsInvalidRuntimePropertiesWhenBootModeIsOmittedBeforeAdapterOpens() {
    TableSchema schema = widgetsSchema("appdb", "public");
    IntegrationRuntime fakeRuntime = new IntegrationRuntime(schema, List.of(), null, List.of());
    IntegrationAdapter adapter =
        new IntegrationAdapter("postgres", "PostgreSQL", schema, fakeRuntime);
    ACTIVE_REGISTRY.set(new SourceAdapterRegistry(List.of(adapter)));

    assertThatThrownBy(
            () ->
                bootSpringApplication(
                    "--dblog.control-plane.enabled=false",
                    "--dblog.runtime.state-path=" + tempDir.resolve("invalid-omitted-state"),
                    "--dblog.source.adapter=postgres",
                    "--dblog.source.id=pg-it",
                    "--dblog.source.tables[0]=public.widgets",
                    "--dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/appdb",
                    "--dblog.source.postgres.username=dblog"))
        .hasRootCauseInstanceOf(BindValidationException.class)
        .hasStackTraceContaining("At least one explicit output sink");

    assertThat(adapter.openCalls.get()).isZero();
  }

  @Test
  @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void omittedBootModeDefaultsToRuntimeAndReplicatesWithControlPlaneDisabled() throws Exception {
    Path statePath = tempDir.resolve("it-pg-omitted-state");
    Path typedSinkPath = tempDir.resolve("it-pg-omitted-sink");
    TableId tableId = new TableId("appdb", "public", "widgets");
    TableSchema schema = widgetsSchema("appdb", "public");

    IntegrationRuntime fakeRuntime =
        new IntegrationRuntime(
            schema,
            List.of(),
            null,
            List.of(liveInsertTx(tableId, "pg-it-tx-1", 77L, "omitted-mode-row")));
    IntegrationAdapter adapter =
        new IntegrationAdapter("postgres", "PostgreSQL", schema, fakeRuntime);
    ACTIVE_REGISTRY.set(new SourceAdapterRegistry(List.of(adapter)));

    AtomicReference<Throwable> bootFailure = new AtomicReference<>();
    AtomicInteger exitCode = new AtomicInteger(-1);
    Thread runnerThread =
        new Thread(
            () -> {
              try {
                ConfigurableApplicationContext context =
                    bootSpringApplication(
                        "--dblog.runtime.state-path=" + statePath,
                        "--dblog.checkpoint.max-events=1",
                        "--dblog.checkpoint.max-interval=PT5S",
                        "--dblog.heartbeat.interval=PT9S",
                        "--dblog.control-plane.enabled=false",
                        "--dblog.sink.typed-h2.path=" + typedSinkPath,
                        "--dblog.source.adapter=postgres",
                        "--dblog.source.id=pg-it-src",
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
            "spring-boot-it-omitted-mode-thread");
    runnerThread.start();
    try {
      assertThat(fakeRuntime.drainedLatch.await(10, TimeUnit.SECONDS)).isTrue();
      requestCooperativeStopAndJoin(fakeRuntime, runnerThread);
    } finally {
      if (runnerThread.isAlive()) {
        requestCooperativeStopAndJoin(fakeRuntime, runnerThread);
      }
    }

    assertThat(runnerThread.isAlive()).isFalse();
    assertThat(bootFailure.get()).isNull();
    assertThat(exitCode.get()).isZero();
    assertThat(fakeRuntime.seenHeartbeatInterval.get()).isEqualTo(Duration.ofSeconds(9));
    assertThat(fakeRuntime.closed.get()).isTrue();

    try (JdbcTypedChangeEventSink verifySink = JdbcTypedChangeEventSink.forH2(typedSinkPath)) {
      verifySink.validateCapturedSchemas(List.of(schema));
      assertThat(
              verifySink
                  .loadCurrentRow(tableId, ImmutableRowImage.of(Map.of("id", 77L)))
                  .orElseThrow())
          .containsEntry("name", "omitted-mode-row");
    }
  }

  private static void requestCooperativeStopAndJoin(
      IntegrationRuntime runtime, Thread runnerThread) throws InterruptedException {
    runtime.stopRequested.set(true);
    runnerThread.join(5_000);
    if (runnerThread.isAlive()) {
      runnerThread.interrupt();
      runnerThread.join(5_000);
    }
  }

  private static ConfigurableApplicationContext bootSpringApplication(String... args) {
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

  private static int awaitPortFile(Path portFile, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      if (Files.isRegularFile(portFile)) {
        String text = Files.readString(portFile).trim();
        if (!text.isEmpty()) {
          return Integer.parseInt(text);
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

  private static TestTransaction liveUpdateTx(
      TableId tableId, String txId, long id, String beforeName, String afterName) {
    ChangeEvent event =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", id),
            Map.of("id", id, "name", beforeName),
            Map.of("id", id, "name", afterName),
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

  @Configuration(proxyBeanMethods = false)
  static class TestAdapterOverrideConfiguration {
    @Bean
    @Primary
    SourceAdapterRegistry sourceAdapterRegistry() {
      SourceAdapterRegistry registry = ACTIVE_REGISTRY.get();
      if (registry == null) {
        throw new IllegalStateException("ACTIVE_REGISTRY was not configured for integration test");
      }
      return registry;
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

  private static final class IntegrationRuntime
      implements WatermarkWindowRuntime<TestTransaction>, MeterBinder {
    private final TableSchema schema;
    private final List<ImmutableRowImage> chunkRows;
    private final TestTransaction inWindowCollisionTx;
    private final Deque<TestTransaction> windowQueue = new ArrayDeque<>();
    private final Deque<TestTransaction> liveQueue;
    private final List<String> acknowledgedTxIds =
        Collections.synchronizedList(new ArrayList<>());
    private final AtomicReference<Duration> seenHeartbeatInterval = new AtomicReference<>();
    private final AtomicReference<MeterRegistry> boundRegistry = new AtomicReference<>();
    private final AtomicBoolean stopRequested = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final CountDownLatch drainedLatch = new CountDownLatch(1);
    private volatile boolean windowActive;
    private volatile int emptyPollsAfterDrain;

    private IntegrationRuntime(
        TableSchema schema,
        List<ImmutableRowImage> chunkRows,
        TestTransaction inWindowCollisionTx,
        List<TestTransaction> liveTxs) {
      this.schema = schema;
      this.chunkRows = List.copyOf(chunkRows);
      this.inWindowCollisionTx = inWindowCollisionTx;
      this.liveQueue = new ArrayDeque<>(liveTxs);
    }

    @Override
    public void bindTo(MeterRegistry registry) {
      boundRegistry.set(registry);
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
      WatermarkWindow window =
          new WatermarkWindow(new WatermarkToken("it-lw-1"), new WatermarkToken("it-hw-1"));
      T value = work.execute(boundReader(reader), window);
      windowActive = true;
      windowQueue.addLast(
          watermarkTx(
              schema.tableId().databaseName(), currentRunId(), "it-wm-lw", window.low().value()));
      if (inWindowCollisionTx != null) {
        windowQueue.addLast(inWindowCollisionTx);
      }
      windowQueue.addLast(
          watermarkTx(
              schema.tableId().databaseName(), currentRunId(), "it-wm-hw", window.high().value()));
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
        windowActive = false;
      }
      TestTransaction next = liveQueue.pollFirst();
      if (next != null) {
        return Optional.of(next);
      }
      emptyPollsAfterDrain++;
      if (emptyPollsAfterDrain >= 2) {
        drainedLatch.countDown();
      }
      if (stopRequested.get()) {
        // Trigger clean cooperative loop exit on the pump thread outside any H2 I/O call.
        Thread.currentThread().interrupt();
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
      return "spring-it-run-1";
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

  private static final class IntegrationAdapter implements SourceAdapter {
    private final String key;
    private final String displayName;
    private final TableSchema schema;
    private final IntegrationRuntime runtime;
    private final AtomicInteger openCalls = new AtomicInteger();
    private final AtomicReference<RelationalSourceConfig> lastConfig = new AtomicReference<>();

    private IntegrationAdapter(
        String key, String displayName, TableSchema schema, IntegrationRuntime runtime) {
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
      lastConfig.set(config);
      return new OpenedSourceRuntime<>(runtime, runtime.chunkReader(), null);
    }
  }
}
