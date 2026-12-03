package io.github.aandreakis.dblog.boot;

import static org.assertj.core.api.Assertions.assertThat;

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
import io.github.aandreakis.dblog.config.DbLogProperties;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.api.RuntimeStateStore;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.support.FakeSourceDialect;
import io.github.aandreakis.dblog.tap.ActiveTap;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.tap.TapConfig;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class NextPrimaryRuntimeSupportTests {
  @TempDir Path tempDir;

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runRuntimeModeWiresCheckpointPolicyHeartbeatIntervalAndObservabilityMetrics()
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-10T00:00:00Z"));
    List<TestTransaction> txs =
        List.of(tx("tx-1", 1), tx("tx-2", 2), tx("tx-3", 3));
    CapturingWatermarkRuntime fakeRuntime = new CapturingWatermarkRuntime(schema, txs);
    FakePostgresAdapter adapter = new FakePostgresAdapter(schema, fakeRuntime);
    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of(adapter));

    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("runtime-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(false);
    properties.getObservability().setMetricsEnabled(true);
    // Custom tuning values that differ from defaults (default checkpoint maxEvents=100, heartbeat=5s)
    properties.getCheckpoint().setMaxEvents(2);
    properties.getCheckpoint().setMaxInterval(Duration.ofMinutes(10));
    properties.getHeartbeat().setInterval(Duration.ofSeconds(13));

    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            NoopTap.INSTANCE);

    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");
    AtomicReference<MeterRegistry> capturedRegistry = new AtomicReference<>();
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath());
        NextPrimaryApplication.SinkResources sinkResources =
            runtimeSupport.buildSinkResources(plan.properties(), plan.sourceConfig())) {
      capturedRegistry.set(sinkResources.meterRegistry());
      // Stop the pump once all 3 transactions have been drained and acknowledged via policy/shutdown.
      fakeRuntime.onDrainedAll =
          () -> {
            // Let checkpoint flush on the 2-event policy before interrupting cleanly via shutdown.
            if (fakeRuntime.emptyPollsAfterDrain >= 2) {
              Thread.currentThread().interrupt();
            }
          };
      // We invoke runtimeSupport directly here so we can inspect the exact MeterRegistry instance.
      Thread runnerThread =
          new Thread(
              () -> {
                try {
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          sinkResources.sink(),
                          sinkResources.meterRegistry(),
                          sinkResources.observability(),
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane()));
                } catch (Exception ignored) {
                  // Thread interrupted once assertions can be checked.
                }
              },
              "next-primary-runtime-test");
      runnerThread.start();
      long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
      while (fakeRuntime.reads < 4 && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
      // After 3 transactions with maxEvents=2 and maxInterval=10m, checkpoint MUST have flushed at tx-2
      // BEFORE shutdown (defaults of 100 events / 5s would have 0 acknowledgments before shutdown!).
      List<String> acksBeforeStop = List.copyOf(fakeRuntime.acknowledgedTxIds);
      Duration seenHeartbeatInterval = fakeRuntime.seenHeartbeatInterval.get();
      runnerThread.interrupt();
      runnerThread.join(3000);
      assertThat(runnerThread.isAlive())
          .as("runtime loop must exit promptly on interrupt")
          .isFalse();

      assertThat(acksBeforeStop)
          .as("dblog.checkpoint.max-events=2 must flush at tx-2 before shutdown")
          .contains("tx-2");
      assertThat(fakeRuntime.acknowledgedTxIds)
          .as("shutdown forceFlush must acknowledge final buffered tx-3")
          .contains("tx-2", "tx-3");
      assertThat(seenHeartbeatInterval)
          .as("dblog.heartbeat.interval=13s must reach runtime.emitHeartbeatIfDue")
          .isEqualTo(Duration.ofSeconds(13));

      MeterRegistry meterRegistry = capturedRegistry.get();
      assertThat(meterRegistry).isNotNull();
      Counter txCounter =
          meterRegistry.find("dblog.transactions.processed").counter();
      Counter cpCounter =
          meterRegistry.find("dblog.checkpoint.advanced").counter();
      assertThat(txCounter)
          .as("ObservabilityRuntimeLoopObserver must register dblog.transactions.processed")
          .isNotNull();
      assertThat(txCounter.count()).isGreaterThanOrEqualTo(3.0d);
      assertThat(cpCounter)
          .as("ObservabilityRuntimeLoopObserver must register dblog.checkpoint.advanced")
          .isNotNull();
      assertThat(cpCounter.count()).isGreaterThanOrEqualTo(1.0d);
    }
  }

  @Test
  void runRuntimeRejectsActiveTapWithoutControlPlane() throws Exception {
    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("runtime-state-tap"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(false);

    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of());
    TapConfig tapConfig = new TapConfig();
    tapConfig.setEnabled(true);
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            new ActiveTap(tapConfig, "run-no-cp", "source-pg"));
    NextPrimaryApplication.RuntimeLaunchPlan plan =
        new NextPrimaryLaunchPlanner().runtimePlan(properties, "postgres");

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath());
        NextPrimaryApplication.SinkResources sinkResources =
            runtimeSupport.buildSinkResources(plan.properties(), plan.sourceConfig())) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          sinkResources.sink(),
                          sinkResources.meterRegistry(),
                          sinkResources.observability(),
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane())))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("dblog.tap.enabled=true requires dblog.control-plane.enabled=true");
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void shutdownHookInterruptsBlockedPumpThreadSoRuntimeExitsPromptly() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-10T00:00:00Z"));
    java.util.concurrent.CountDownLatch blockedInRead = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch hookRegistered = new java.util.concurrent.CountDownLatch(1);
    AtomicReference<Thread> capturedHook = new AtomicReference<>();
    AtomicReference<Throwable> runnerError = new AtomicReference<>();

    CapturingWatermarkRuntime blockingRuntime =
        new CapturingWatermarkRuntime(schema, List.of()) {
          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            blockedInRead.countDown();
            try {
              Thread.sleep(Duration.ofSeconds(30).toMillis());
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
            }
            return Optional.empty();
          }
        };
    FakePostgresAdapter adapter = new FakePostgresAdapter(schema, blockingRuntime);
    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of(adapter));

    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("shutdown-hook-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(false);

    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            NoopTap.INSTANCE,
            hook -> {
              capturedHook.set(hook);
              hookRegistered.countDown();
            },
            hook -> {},
            Duration.ofMillis(200));
    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath());
        NextPrimaryApplication.SinkResources sinkResources =
            runtimeSupport.buildSinkResources(plan.properties(), plan.sourceConfig())) {
      Thread runnerThread =
          new Thread(
              () -> {
                try {
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          sinkResources.sink(),
                          sinkResources.meterRegistry(),
                          sinkResources.observability(),
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane()));
                } catch (Throwable failure) {
                  runnerError.set(failure);
                }
              },
              "next-primary-shutdown-hook-test");
      runnerThread.start();
      assertThat(hookRegistered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      assertThat(blockedInRead.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

      Thread hook = capturedHook.get();
      assertThat(hook).isNotNull();
      hook.start();
      hook.join(2000);

      runnerThread.join(1500);
      boolean alive = runnerThread.isAlive();
      if (alive) {
        runnerThread.interrupt();
        runnerThread.join(2000);
      }
      assertThat(alive)
          .as("shutdown hook must interrupt a blocked pump thread so SIGTERM does not hang")
          .isFalse();
      assertThat(runnerError.get()).isNull();
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runRuntimeDefaultPreservesFailedClosedObservabilityAcrossApplicationClose()
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-10T00:00:00Z"));
    CapturingWatermarkRuntime failingRuntime =
        new CapturingWatermarkRuntime(schema, List.of()) {
          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            throw new IllegalStateException("fatal loop crash");
          }
        };
    FakePostgresAdapter adapter = new FakePostgresAdapter(schema, failingRuntime);
    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of(adapter));

    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("fail-closed-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(false);
    properties.getObservability().setMetricsEnabled(true);

    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            NoopTap.INSTANCE);
    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath());
        NextPrimaryApplication.SinkResources sinkResources =
            runtimeSupport.buildSinkResources(plan.properties(), plan.sourceConfig())) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          sinkResources.sink(),
                          sinkResources.meterRegistry(),
                          sinkResources.observability(),
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane())))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("fatal loop crash");

      assertThat(sinkResources.observability().requestSubmissionAvailability().available())
          .isFalse();
      assertThat(sinkResources.observability().requestSubmissionAvailability().message())
          .as("application.close() must not overwrite failed-closed observability with stopped")
          .contains("failed closed");
      assertThat(
              sinkResources
                  .meterRegistry()
                  .find("dblog.runtime.fail_closed.total")
                  .counter()
                  .count())
          .isEqualTo(1.0d);
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void shutdownDoesNotDeleteBoundPortFileOverwrittenByAnotherProcess() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-10T00:00:00Z"));
    Path sharedPortFile = tempDir.resolve("shared-control-plane.port");
    java.util.concurrent.CountDownLatch hookRegistered = new java.util.concurrent.CountDownLatch(1);
    AtomicReference<Thread> capturedHook = new AtomicReference<>();
    AtomicReference<Throwable> runnerError = new AtomicReference<>();

    CapturingWatermarkRuntime idleRuntime =
        new CapturingWatermarkRuntime(schema, List.of()) {
          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            try {
              Thread.sleep(25);
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
            }
            return Optional.empty();
          }
        };
    FakePostgresAdapter adapter = new FakePostgresAdapter(schema, idleRuntime);
    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of(adapter));

    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("shared-port-file-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(true);
    properties.getControlPlane().setHost("127.0.0.1");
    properties.getControlPlane().setPort(0);
    properties.getControlPlane().setPortFile(sharedPortFile);

    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            NoopTap.INSTANCE,
            hook -> {
              capturedHook.set(hook);
              hookRegistered.countDown();
            },
            hook -> {});
    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath());
        NextPrimaryApplication.SinkResources sinkResources =
            runtimeSupport.buildSinkResources(plan.properties(), plan.sourceConfig())) {
      Thread runnerThread =
          new Thread(
              () -> {
                try {
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          sinkResources.sink(),
                          sinkResources.meterRegistry(),
                          sinkResources.observability(),
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane()));
                } catch (Throwable failure) {
                  runnerError.set(failure);
                }
              },
              "next-primary-portfile-race-test");
      runnerThread.start();
      assertThat(hookRegistered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      assertThat(java.nio.file.Files.exists(sharedPortFile)).isTrue();
      String processAPort = java.nio.file.Files.readString(sharedPortFile).trim();
      assertThat(Integer.parseInt(processAPort)).isPositive();

      // Simulate Process B taking over the shared port file with its own bound port.
      String processBPort = Integer.toString(Integer.parseInt(processAPort) == 59999 ? 59998 : 59999);
      java.nio.file.Files.writeString(sharedPortFile, processBPort);

      Thread hook = capturedHook.get();
      assertThat(hook).isNotNull();
      hook.start();
      hook.join(2000);
      runnerThread.join(3000);

      assertThat(runnerThread.isAlive()).isFalse();
      assertThat(runnerError.get()).isNull();
      assertThat(java.nio.file.Files.exists(sharedPortFile))
          .as("Process A shutdown must not delete Process B's live port file")
          .isTrue();
      assertThat(java.nio.file.Files.readString(sharedPortFile).trim()).isEqualTo(processBPort);
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void shutdownDeletesBoundPortFileWhenContentStillMatchesThisProcess() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-10T00:00:00Z"));
    Path ownPortFile = tempDir.resolve("own-control-plane.port");
    java.util.concurrent.CountDownLatch hookRegistered = new java.util.concurrent.CountDownLatch(1);
    AtomicReference<Thread> capturedHook = new AtomicReference<>();
    AtomicReference<Throwable> runnerError = new AtomicReference<>();

    CapturingWatermarkRuntime idleRuntime =
        new CapturingWatermarkRuntime(schema, List.of()) {
          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            try {
              Thread.sleep(25);
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
            }
            return Optional.empty();
          }
        };
    FakePostgresAdapter adapter = new FakePostgresAdapter(schema, idleRuntime);
    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of(adapter));

    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("own-port-file-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(true);
    properties.getControlPlane().setHost("127.0.0.1");
    properties.getControlPlane().setPort(0);
    properties.getControlPlane().setPortFile(ownPortFile);

    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            NoopTap.INSTANCE,
            hook -> {
              capturedHook.set(hook);
              hookRegistered.countDown();
            },
            hook -> {});
    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath());
        NextPrimaryApplication.SinkResources sinkResources =
            runtimeSupport.buildSinkResources(plan.properties(), plan.sourceConfig())) {
      Thread runnerThread =
          new Thread(
              () -> {
                try {
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          sinkResources.sink(),
                          sinkResources.meterRegistry(),
                          sinkResources.observability(),
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane()));
                } catch (Throwable failure) {
                  runnerError.set(failure);
                }
              },
              "next-primary-own-portfile-test");
      runnerThread.start();
      assertThat(hookRegistered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      assertThat(java.nio.file.Files.exists(ownPortFile)).isTrue();

      Thread hook = capturedHook.get();
      assertThat(hook).isNotNull();
      hook.start();
      hook.join(2000);
      runnerThread.join(3000);

      assertThat(runnerThread.isAlive()).isFalse();
      assertThat(runnerError.get()).isNull();
      assertThat(java.nio.file.Files.exists(ownPortFile))
          .as("shutdown must remove its own port file when unmodified")
          .isFalse();
    }
  }

  @Test
  void deleteBoundPortFileIgnoresNullPortAndPreservesMismatchedContent() throws Exception {
    Path portFile = tempDir.resolve("helper-port-file.port");
    NextPrimaryRuntimeSupport.publishBoundPortFile(portFile, 18085);
    assertThat(java.nio.file.Files.readString(portFile)).isEqualTo("18085");

    // Null expectedBoundPort (e.g. startup failed before publishing) must leave existing file alone.
    NextPrimaryRuntimeSupport.deleteBoundPortFile(portFile, null);
    assertThat(java.nio.file.Files.exists(portFile)).isTrue();

    // Mismatched port must leave file alone.
    NextPrimaryRuntimeSupport.deleteBoundPortFile(portFile, 18086);
    assertThat(java.nio.file.Files.exists(portFile)).isTrue();

    // Matching port deletes cleanly.
    NextPrimaryRuntimeSupport.deleteBoundPortFile(portFile, 18085);
    assertThat(java.nio.file.Files.exists(portFile)).isFalse();
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void cooperativeShutdownAwaitsCleanupWithoutInterruptingActiveSinkOrClose() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-10T00:00:00Z"));
    java.util.concurrent.CountDownLatch inSinkWrite = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch allowSinkFinish = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch hookRegistered = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean sinkInterrupted =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicBoolean closeObservedInterrupt =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicBoolean sinkClosed =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    AtomicReference<Thread> capturedHook = new AtomicReference<>();
    AtomicReference<Throwable> runnerError = new AtomicReference<>();

    CapturingWatermarkRuntime runtime =
        new CapturingWatermarkRuntime(schema, List.of(tx("tx-1", 1)));
    FakePostgresAdapter adapter = new FakePostgresAdapter(schema, runtime);
    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of(adapter));

    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("coop-shutdown-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(false);

    io.github.aandreakis.dblog.sink.api.ChangeEventSink slowSink =
        new io.github.aandreakis.dblog.sink.api.ChangeEventSink() {
          @Override
          public void appendEvents(List<ChangeEvent> events) {
            inSinkWrite.countDown();
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (allowSinkFinish.getCount() > 0 && System.nanoTime() < deadline) {
              if (Thread.currentThread().isInterrupted()) {
                sinkInterrupted.set(true);
                break;
              }
              Thread.onSpinWait();
            }
          }

          @Override
          public void close() {
            closeObservedInterrupt.set(Thread.currentThread().isInterrupted());
            sinkClosed.set(true);
          }
        };

    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            NoopTap.INSTANCE,
            hook -> {
              capturedHook.set(hook);
              hookRegistered.countDown();
            },
            hook -> {});
    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath())) {
      io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability observability =
          new io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability();
      Thread runnerThread =
          new Thread(
              () -> {
                try {
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          slowSink,
                          null,
                          observability,
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane()));
                } catch (Throwable failure) {
                  runnerError.set(failure);
                }
              },
              "next-primary-coop-shutdown-test");
      runnerThread.start();
      assertThat(hookRegistered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      assertThat(inSinkWrite.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

      Thread hook = capturedHook.get();
      hook.start();
      // While sink is still writing, hook must WAIT for cleanup instead of returning immediately.
      Thread.sleep(150);
      assertThat(hook.isAlive())
          .as("shutdown hook must wait for pump cleanup latch before returning to JVM halt")
          .isTrue();
      assertThat(sinkInterrupted.get())
          .as("cooperative shutdown must not interrupt an active sink write within grace window")
          .isFalse();

      allowSinkFinish.countDown();
      hook.join(3000);
      runnerThread.join(3000);

      assertThat(hook.isAlive()).isFalse();
      assertThat(runnerThread.isAlive()).isFalse();
      assertThat(runnerError.get()).isNull();
      assertThat(sinkInterrupted.get()).isFalse();
      assertThat(sinkClosed.get()).isTrue();
      assertThat(closeObservedInterrupt.get())
          .as("application.close() must not run with thread interrupt bit set")
          .isFalse();
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void shutdownHookRecognizesRetryingSinkStopRequestedAbortAsCleanShutdown() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-10T00:00:00Z"));
    java.util.concurrent.CountDownLatch enteredSinkRetry = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch hookRegistered = new java.util.concurrent.CountDownLatch(1);
    AtomicReference<Thread> capturedHook = new AtomicReference<>();
    AtomicReference<Throwable> runnerError = new AtomicReference<>();

    CapturingWatermarkRuntime runtime =
        new CapturingWatermarkRuntime(schema, List.of(tx("tx-1", 1)));
    FakePostgresAdapter adapter = new FakePostgresAdapter(schema, runtime);
    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of(adapter));

    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("retrying-sink-shutdown-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(false);

    io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability observability =
        new io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability();
    java.util.concurrent.CountDownLatch stopSignaled = new java.util.concurrent.CountDownLatch(1);
    io.github.aandreakis.dblog.sink.api.ChangeEventSink stoppableSink =
        new io.github.aandreakis.dblog.sink.api.ChangeEventSink() {
          @Override
          public void appendEvents(List<ChangeEvent> events) {
            enteredSinkRetry.countDown();
            try {
              stopSignaled.await(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
              // Simulate stopRequested wake BEFORE pumpThread.interrupt() runs (not interrupted).
            }
            // Clear interrupt status to reproduce the exact race where sink.requestStop() wakes
            // appendEvents without an active thread interrupt and attaches InterruptedException
            // only in getSuppressed() (or throws stopRequested abort).
            Thread.interrupted();
            IllegalStateException abort =
                new IllegalStateException(
                    "Sink retry loop was stopped before the target became reachable again");
            abort.addSuppressed(
                new IllegalStateException(
                    "Sink retry loop was interrupted while waiting to retry",
                    new InterruptedException("stop")));
            throw abort;
          }

          @Override
          public void requestStop() {
            stopSignaled.countDown();
          }
        };

    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            NoopTap.INSTANCE,
            hook -> {
              capturedHook.set(hook);
              hookRegistered.countDown();
            },
            hook -> {});
    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath())) {
      Thread runnerThread =
          new Thread(
              () -> {
                try {
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          stoppableSink,
                          null,
                          observability,
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane()));
                } catch (Throwable failure) {
                  runnerError.set(failure);
                }
              },
              "next-primary-retrying-sink-stop-test");
      runnerThread.start();
      assertThat(hookRegistered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      assertThat(enteredSinkRetry.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      Thread.sleep(30);

      Thread hook = capturedHook.get();
      hook.start();
      hook.join(3000);
      runnerThread.join(3000);

      assertThat(hook.isAlive()).isFalse();
      assertThat(runnerThread.isAlive()).isFalse();
      assertThat(runnerError.get())
          .as("stopRequested abort from RetryingTargetChangeEventSink must exit cleanly on shutdown")
          .isNull();
      assertThat(observability.isFailedClosed()).isFalse();
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void shutdownPreservesPortFileReplacedAtomicallyWithSamePortButDifferentInode() throws Exception {
    // The guard under test compares file keys (inodes). Where the file system reports none, as on
    // Windows, shutdown can only compare the port text, so this case cannot be told apart there.
    org.junit.jupiter.api.Assumptions.assumeTrue(
        java.nio.file.Files.readAttributes(
                    tempDir, java.nio.file.attribute.BasicFileAttributes.class)
                .fileKey()
            != null,
        "the file system reports no file key");
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-10T00:00:00Z"));
    Path sharedPortFile = tempDir.resolve("same-port-new-inode.port");
    java.util.concurrent.CountDownLatch hookRegistered = new java.util.concurrent.CountDownLatch(1);
    AtomicReference<Thread> capturedHook = new AtomicReference<>();
    AtomicReference<Throwable> runnerError = new AtomicReference<>();

    CapturingWatermarkRuntime idleRuntime = new CapturingWatermarkRuntime(schema, List.of());
    FakePostgresAdapter adapter = new FakePostgresAdapter(schema, idleRuntime);
    SourceAdapterRegistry registry = new SourceAdapterRegistry(List.of(adapter));

    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(tempDir.resolve("same-port-inode-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    properties.getSink().getNoop().setEnabled(true);
    properties.getControlPlane().setEnabled(true);
    properties.getControlPlane().setHost("127.0.0.1");
    properties.getControlPlane().setPort(0);
    properties.getControlPlane().setPortFile(sharedPortFile);

    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    NextPrimaryRuntimeSupport runtimeSupport =
        new NextPrimaryRuntimeSupport(
            registry,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            NoopTap.INSTANCE,
            hook -> {
              capturedHook.set(hook);
              hookRegistered.countDown();
            },
            hook -> {});
    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(plan.statePath());
        NextPrimaryApplication.SinkResources sinkResources =
            runtimeSupport.buildSinkResources(plan.properties(), plan.sourceConfig())) {
      Thread runnerThread =
          new Thread(
              () -> {
                try {
                  runtimeSupport.runRuntimeDefault(
                      new NextPrimaryApplication.RuntimeLaunchContext(
                          registry,
                          plan.adapterKey(),
                          plan.sourceConfig(),
                          stateStore,
                          sinkResources.sink(),
                          sinkResources.meterRegistry(),
                          sinkResources.observability(),
                          plan.chunkSize(),
                          plan.transactionWaitTimeout(),
                          plan.checkpointFlushPolicy(),
                          plan.heartbeatInterval(),
                          plan.controlPlane()));
                } catch (Throwable failure) {
                  runnerError.set(failure);
                }
              },
              "next-primary-inode-guard-test");
      runnerThread.start();
      assertThat(hookRegistered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      String processAPort = java.nio.file.Files.readString(sharedPortFile).trim();

      // Simulate Process B replacing the port file atomically with the EXACT SAME port integer.
      NextPrimaryRuntimeSupport.publishBoundPortFile(sharedPortFile, Integer.parseInt(processAPort));
      assertThat(java.nio.file.Files.readString(sharedPortFile).trim()).isEqualTo(processAPort);

      Thread hook = capturedHook.get();
      hook.start();
      hook.join(3000);
      runnerThread.join(3000);

      assertThat(runnerThread.isAlive()).isFalse();
      assertThat(runnerError.get()).isNull();
      assertThat(java.nio.file.Files.exists(sharedPortFile))
          .as("Process A must not delete Process B's port file with a different inode even if port text matches")
          .isTrue();
      assertThat(java.nio.file.Files.readString(sharedPortFile).trim()).isEqualTo(processAPort);
    }
  }

  private static TestTransaction tx(String id, int ordinal) {
    ChangeEvent event =
        ChangeEventTestFixtures.fromRowMaps(
            new TableId("appdb", "public", "widgets"),
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", (long) ordinal),
            null,
            Map.of("id", (long) ordinal),
            new OpaqueSourcePosition("lsn:" + ordinal),
            id,
            null);
    return new TestTransaction(id, new OpaqueSourcePosition("lsn:" + ordinal), List.of(event));
  }

  private record TestTransaction(
      String transactionId, SourcePosition checkpointPosition, List<ChangeEvent> events)
      implements SourceTransaction<SourcePosition> {
    @Override
    public Instant commitTimestamp() {
      return Instant.parse("2026-04-10T00:00:00Z");
    }
  }

  private static class CapturingWatermarkRuntime
      implements WatermarkWindowRuntime<TestTransaction> {
    private final TableSchema schema;
    private final Deque<TestTransaction> pending;
    private final List<String> acknowledgedTxIds =
        java.util.Collections.synchronizedList(new ArrayList<>());
    private final AtomicReference<Duration> seenHeartbeatInterval = new AtomicReference<>();
    private volatile int reads;
    private volatile int emptyPollsAfterDrain;
    private Runnable onDrainedAll = () -> {};

    private CapturingWatermarkRuntime(TableSchema schema, List<TestTransaction> transactions) {
      this.schema = schema;
      this.pending = new ArrayDeque<>(transactions);
    }

    @Override
    public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
        TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Optional<TestTransaction> readPendingTransaction() {
      reads++;
      TestTransaction next = pending.pollFirst();
      if (next == null) {
        emptyPollsAfterDrain++;
        onDrainedAll.run();
      }
      return Optional.ofNullable(next);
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
      return "run-test";
    }
  }

  private static final class FakePostgresAdapter implements SourceAdapter {
    private final TableSchema schema;
    private final CapturingWatermarkRuntime runtime;

    private FakePostgresAdapter(TableSchema schema, CapturingWatermarkRuntime runtime) {
      this.schema = schema;
      this.runtime = runtime;
    }

    @Override
    public String key() {
      return "postgres";
    }

    @Override
    public String displayName() {
      return "PostgreSQL";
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
      return new OpenedSourceRuntime<>(runtime, new NoopChunkReader(), null);
    }
  }

  private static final class NoopChunkReader implements SourceChunkReader {
    @Override
    public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(
        Connection connection, TableSchema schema) {
      return Optional.empty();
    }

    @Override
    public Optional<Chunk> nextTableChunk(
        Connection connection,
        String jobId,
        TableSchema schema,
        PrimaryKeyTuple startAfterPrimaryKey,
        PrimaryKeyTuple stopAtPrimaryKey,
        int chunkSize) {
      return Optional.empty();
    }

    @Override
    public Optional<Chunk> targetedPrimaryKeyTuples(
        Connection connection,
        String jobId,
        TableSchema schema,
        List<PrimaryKeyTuple> requestedPrimaryKeys) {
      return Optional.empty();
    }
  }
}
