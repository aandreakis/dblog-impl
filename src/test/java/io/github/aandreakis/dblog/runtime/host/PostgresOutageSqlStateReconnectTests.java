package io.github.aandreakis.dblog.runtime.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.adapter.api.BoundChunkReader;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWork;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime;
import io.github.aandreakis.dblog.adapter.postgres.internal.JdbcPostgresReplicationSlotManager;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresReplicationSlotConfig;
import io.github.aandreakis.dblog.config.PostgresResourceOwnership;
import io.github.aandreakis.dblog.core.checkpoint.CheckpointFlushPolicy;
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
import io.github.aandreakis.dblog.core.reconcile.WindowReconciler;
import io.github.aandreakis.dblog.core.request.CoreRequestExecutionException;
import io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator;
import io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestState;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.runtime.loop.RuntimeRequestPump;
import io.github.aandreakis.dblog.runtime.loop.RuntimeStreamingPump;
import io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Deterministic non-Docker reconnect hardening tests driving real {@link
 * RetryingWatermarkWindowRuntime}, {@link RuntimeRequestPump}, {@link RuntimeFailureClassifier},
 * and {@link JdbcPostgresReplicationSlotManager} across PostgreSQL outage SQLStates.
 */
class PostgresOutageSqlStateReconnectTests {
  private static final TableId WIDGETS = new TableId("appdb", "public", "widgets");

  @TempDir Path tempDir;

  @Test
  @Timeout(value = 15, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void recoversStreamingWithZeroLostEventsAcrossTransientPostgresOutageSqlStates()
      throws Exception {
    TableSchema schema = widgetsSchema();
    List<SQLException> transientSqlStates =
        List.of(
            new SQLException("FATAL: terminating connection due to administrator command", "57P01"),
            new SQLException("FATAL: terminating connection due to crash shutdown", "57P02"),
            new SQLException("FATAL: the database system is starting up", "57P03"),
            new SQLException("FATAL: sorry, too many clients already", "53300"),
            new SQLException("ERROR: deadlock detected", "40P01"),
            new SQLException("ERROR: could not serialize access due to concurrent update", "40001"),
            new SQLTransientConnectionException(
                "PostgreSQL logical slot is already active and temporarily unavailable: dblog_slot",
                "55006"));
    for (SQLException sqlEx : transientSqlStates) {
      assertThat(RuntimeFailureClassifier.classifySource(sqlEx))
          .as("SQLState %s must classify as RETRYABLE_AVAILABILITY", sqlEx.getSQLState())
          .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
    }

    // Build a scripted sequence of handles covering every transient outage SQLState across
    // streaming reads, reopen attempts, heartbeats, and acknowledgments without losing any event.
    ScriptedHandle handle1 =
        new ScriptedHandle(
            schema,
            "run-1",
            List.of(
                Step.tx(tx("tx-1", 1L, "before-57P01")),
                Step.failRead(
                    new SQLException(
                        "FATAL: terminating connection due to administrator command", "57P01"))));

    ScriptedHandle handle2 =
        new ScriptedHandle(
            schema,
            "run-2",
            List.of(
                Step.tx(tx("tx-2", 2L, "after-57P01-57P03-55006")),
                Step.failRead(
                    new SQLException(
                        "FATAL: terminating connection due to crash shutdown", "57P02"))));

    ScriptedHandle handle3 =
        new ScriptedHandle(
            schema,
            "run-3",
            List.of(
                Step.tx(tx("tx-3", 3L, "after-57P02-53300")),
                Step.failRead(new SQLException("ERROR: deadlock detected", "40P01"))));

    ScriptedHandle handle4 =
        new ScriptedHandle(
            schema,
            "run-4",
            List.of(
                Step.tx(tx("tx-4", 4L, "after-40P01")),
                Step.failRead(
                    new SQLException(
                        "ERROR: could not serialize access due to concurrent update", "40001"))));

    CountDownLatch allDelivered = new CountDownLatch(1);
    ScriptedHandle handle5 =
        new ScriptedHandle(
            schema,
            "run-5",
            List.of(Step.tx(tx("tx-5", 5L, "after-40001-recovered"))));

    Deque<OpenerStep> reopenScript =
        new ArrayDeque<>(
            List.of(
                // After 57P01: first reopen hits 57P03 (starting up), second hits 55006 (active slot),
                // third opens handle2 cleanly.
                OpenerStep.fail(
                    new SQLException("FATAL: the database system is starting up", "57P03")),
                OpenerStep.fail(
                    new SQLTransientConnectionException(
                        "PostgreSQL logical slot is already active and temporarily unavailable: dblog_slot",
                        "55006")),
                OpenerStep.open(handle2),
                // After 57P02: first reopen hits 53300 (too_many_connections), second opens handle3.
                OpenerStep.fail(
                    new SQLException("FATAL: sorry, too many clients already", "53300")),
                OpenerStep.open(handle3),
                // After 40P01: opens handle4.
                OpenerStep.open(handle4),
                // After 40001: opens handle5.
                OpenerStep.open(handle5)));

    DbLogRuntimeObservability observability = new DbLogRuntimeObservability();
    observability.runtimeStarted("runtime", "postgres");
    observability.sourceUp();
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    AtomicInteger reopenCalls = new AtomicInteger();

    List<ChangeEvent> appliedEvents = new CopyOnWriteArrayList<>();
    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("pg-outage-streaming-state"));
        RetryingWatermarkWindowRuntime<TestTransaction, ScriptedHandle> retrying =
            new RetryingWatermarkWindowRuntime<>(
                "PostgreSQL",
                observability,
                meterRegistry,
                handle1,
                Duration.ofMillis(5),
                () -> {
                  reopenCalls.incrementAndGet();
                  OpenerStep next = reopenScript.pollFirst();
                  if (next == null) {
                    throw new AssertionError("Unexpected extra reopen attempt");
                  }
                  if (next.failure != null) {
                    throw next.failure;
                  }
                  return next.handle;
                })) {
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              retrying,
              events -> {
                appliedEvents.addAll(events);
                if (appliedEvents.size() >= 5) {
                  allDelivered.countDown();
                }
              },
              new CheckpointFlushPolicy(1, Duration.ofSeconds(5)),
              observability.observerCurrent("postgres", meterRegistry),
              Duration.ofSeconds(5),
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> requestPump =
          new RuntimeRequestPump<>(
              streamingPump,
              observability.observerCurrent("postgres", meterRegistry),
              Duration.ofMillis(50),
              new AtomicBoolean(false));
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinatorFor(schema, retrying, new EmptyChunkReader(), stateStore);

      AtomicReference<Throwable> pumpError = new AtomicReference<>();
      Thread pumpThread =
          new Thread(
              () -> {
                try {
                  requestPump.runUntilStopped(coordinator, "runtime-streaming");
                } catch (Throwable failure) {
                  pumpError.set(failure);
                }
              },
              "pg-outage-streaming-pump");
      pumpThread.start();
      try {
        assertThat(allDelivered.await(10, TimeUnit.SECONDS))
            .as("all 5 transactions must be delivered across 57P01/57P03/55006/57P02/53300/40P01/40001")
            .isTrue();
      } finally {
        requestPump.requestStop();
        pumpThread.join(5_000);
        if (pumpThread.isAlive()) {
          pumpThread.interrupt();
          pumpThread.join(5_000);
        }
      }

      assertThat(pumpThread.isAlive()).isFalse();
      assertThat(pumpError.get()).isNull();
      assertThat(reopenCalls.get()).isEqualTo(7);
      assertThat(observability.isFailedClosed()).isFalse();
      assertThat(observability.sourceStatus().state()).isEqualTo("UP");
      assertThat(appliedEvents)
          .extracting(e -> e.afterRow().get("name"))
          .containsExactly(
              "before-57P01",
              "after-57P01-57P03-55006",
              "after-57P02-53300",
              "after-40P01",
              "after-40001-recovered");
      assertThat(handle1.closed.get()).isTrue();
      assertThat(handle2.closed.get()).isTrue();
      assertThat(handle3.closed.get()).isTrue();
      assertThat(handle4.closed.get()).isTrue();
    }
  }

  @Test
  @Timeout(value = 15, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void recoversActiveDumpWindowInterruptedBy57P01And57P03AndActiveSlot55006() throws Exception {
    TableSchema schema = widgetsSchema();
    List<ImmutableRowImage> chunkRows =
        List.of(
            ImmutableRowImage.of(Map.of("id", 1L, "name", "chunk-one")),
            ImmutableRowImage.of(Map.of("id", 2L, "name", "chunk-two")));

    // First handle fails right inside executeChunkReadInWatermarkWindow with PostgreSQL 57P01.
    ScriptedHandle failingWindowHandle = new ScriptedHandle(schema, "run-win-1", List.of());
    failingWindowHandle.failNextWindowCall =
        new SQLException("FATAL: terminating connection due to administrator command", "57P01");

    // Second handle executes the dump window cleanly and emits LOW + HIGH watermarks.
    ScriptedHandle recoveredHandle = new ScriptedHandle(schema, "run-win-2", List.of());

    // Simulate real JdbcPostgresReplicationSlotManager active-slot 55006 overlap during reopen,
    // preceded by 57P03 (database system is starting up).
    JdbcPostgresReplicationSlotManager realSlotManager = new JdbcPostgresReplicationSlotManager();
    Connection activeSlotConnection = mockSlotQueryConnection(true);
    Connection freeSlotConnection = mockSlotQueryConnection(false);
    PostgresReplicationSlotConfig slotConfig =
        new PostgresReplicationSlotConfig(
            "dblog_outage_slot",
            "appdb",
            "pgoutput",
            false,
            false,
            false,
            PostgresResourceOwnership.DBLOG_MANAGED);

    AtomicInteger reopenAttempt = new AtomicInteger();
    List<ChangeEvent> appliedEvents = new CopyOnWriteArrayList<>();
    CountDownLatch dumpCompletedLatch = new CountDownLatch(1);

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("pg-outage-window-state"));
        RetryingWatermarkWindowRuntime<TestTransaction, ScriptedHandle> retrying =
            new RetryingWatermarkWindowRuntime<>(
                "PostgreSQL",
                new SimpleMeterRegistry(),
                failingWindowHandle,
                Duration.ofMillis(5),
                () -> {
                  int attempt = reopenAttempt.incrementAndGet();
                  if (attempt == 1) {
                    throw new SQLException("FATAL: the database system is starting up", "57P03");
                  }
                  if (attempt == 2) {
                    // Calls the real JdbcPostgresReplicationSlotManager to produce real 55006 overlap.
                    realSlotManager.ensureLogicalSlot(activeSlotConnection, slotConfig);
                    throw new AssertionError("expected active slot to throw 55006");
                  }
                  realSlotManager.ensureLogicalSlot(freeSlotConnection, slotConfig);
                  return recoveredHandle;
                })) {
      DumpRequest request =
          stateStore.dumpRequests().createGenerated(DumpScope.TABLE, WIDGETS, List.of());
      SingleChunkReader chunkReader = new SingleChunkReader(chunkRows);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinatorFor(schema, retrying, chunkReader, stateStore);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              retrying,
              events -> {
                appliedEvents.addAll(events);
                if (appliedEvents.size() >= 2) {
                  dumpCompletedLatch.countDown();
                }
              },
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> requestPump = new RuntimeRequestPump<>(streamingPump);

      AtomicReference<Throwable> pumpFailure = new AtomicReference<>();
      Thread pumpThread =
          new Thread(
              () -> {
                try {
                  requestPump.runUntilStopped(coordinator, "runtime-streaming");
                } catch (Throwable failure) {
                  pumpFailure.set(failure);
                }
              },
              "pg-outage-window-pump");
      pumpThread.start();
      try {
        assertThat(dumpCompletedLatch.await(10, TimeUnit.SECONDS))
            .as("dump request must recover from 57P01 -> 57P03 -> real 55006 active slot and emit all chunk rows")
            .isTrue();

        // Wait briefly for DumpRequestState.COMPLETED commit in H2 before stopping pump.
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (stateStore.dumpRequests().loadStatus(request.requestId()).orElseThrow().state()
                != DumpRequestState.COMPLETED
            && System.nanoTime() < deadline) {
          Thread.sleep(10L);
        }
      } finally {
        requestPump.requestStop();
        pumpThread.join(5_000);
        if (pumpThread.isAlive()) {
          pumpThread.interrupt();
          pumpThread.join(5_000);
        }
      }

      assertThat(pumpThread.isAlive()).isFalse();
      assertThat(pumpFailure.get()).isNull();
      assertThat(reopenAttempt.get()).isEqualTo(3);
      assertThat(stateStore.dumpRequests().loadStatus(request.requestId()).orElseThrow().state())
          .isEqualTo(DumpRequestState.COMPLETED);
      assertThat(appliedEvents)
          .extracting(e -> e.afterRow().get("name"))
          .containsExactly("chunk-one", "chunk-two");
    }
  }

  @Test
  void failsHardImmediatelyOnPostgresContractBreaches42501And42P01WithoutRetrying()
      throws Exception {
    TableSchema schema = widgetsSchema();
    List<SQLException> contractBreaches =
        List.of(
            new SQLException("ERROR: permission denied for table widgets", "42501"),
            new SQLException("ERROR: relation \"public.widgets\" does not exist", "42P01"));

    for (SQLException breach : contractBreaches) {
      assertThat(RuntimeFailureClassifier.classifySource(breach))
          .as("SQLState %s must classify as FAIL_HARD_CONTRACT_BREACH", breach.getSQLState())
          .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);

      // 1) Streaming path must fail immediately without invoking opener.
      AtomicInteger streamingReopens = new AtomicInteger();
      ScriptedHandle streamingHandle =
          new ScriptedHandle(schema, "run-hard-stream", List.of(Step.failRead(breach)));
      try (RetryingWatermarkWindowRuntime<TestTransaction, ScriptedHandle> retrying =
          new RetryingWatermarkWindowRuntime<>(
              "PostgreSQL",
              new SimpleMeterRegistry(),
              streamingHandle,
              Duration.ofMillis(1),
              () -> {
                streamingReopens.incrementAndGet();
                throw new AssertionError("Contract breach must never trigger reconnect reopen");
              })) {
        assertThatThrownBy(retrying::readPendingTransaction).isSameAs(breach);
        assertThat(streamingReopens.get()).isZero();
      }

      // 2) Active dump window path inside RuntimeRequestPump.runUntilStopped must fail hard.
      AtomicInteger windowReopens = new AtomicInteger();
      ScriptedHandle windowHandle = new ScriptedHandle(schema, "run-hard-win", List.of());
      windowHandle.failNextWindowCall = breach;
      try (H2RuntimeStateStore stateStore =
              new H2RuntimeStateStore(
                  tempDir.resolve("pg-hard-breach-" + breach.getSQLState()));
          RetryingWatermarkWindowRuntime<TestTransaction, ScriptedHandle> retrying =
              new RetryingWatermarkWindowRuntime<>(
                  "PostgreSQL",
                  new SimpleMeterRegistry(),
                  windowHandle,
                  Duration.ofMillis(1),
                  () -> {
                    windowReopens.incrementAndGet();
                    throw new AssertionError("Contract breach during window must never reopen");
                  })) {
        stateStore.dumpRequests().createGenerated(DumpScope.TABLE, WIDGETS, List.of());
        RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
            coordinatorFor(
                schema,
                retrying,
                new SingleChunkReader(
                    List.of(ImmutableRowImage.of(Map.of("id", 1L, "name", "row-1")))),
                stateStore);
        RuntimeStreamingPump<TestTransaction> streamingPump =
            new RuntimeStreamingPump<>(retrying, events -> {}, NoopTap.INSTANCE);
        RuntimeRequestPump<TestTransaction> requestPump = new RuntimeRequestPump<>(streamingPump);

        AtomicReference<Throwable> windowFailure = new AtomicReference<>();
        Thread windowPumpThread =
            new Thread(
                () -> {
                  try {
                    requestPump.runUntilStopped(coordinator, "runtime-streaming");
                  } catch (Throwable failure) {
                    windowFailure.set(failure);
                  }
                },
                "pg-contract-breach-pump-" + breach.getSQLState());
        windowPumpThread.start();
        try {
          windowPumpThread.join(2_000);
          assertThat(windowPumpThread.isAlive())
              .as(
                  "SQLState %s must fail hard immediately rather than looping in RuntimeRequestPump",
                  breach.getSQLState())
              .isFalse();
        } finally {
          requestPump.requestStop();
          windowPumpThread.interrupt();
          windowPumpThread.join(2_000);
        }
        assertThat(windowFailure.get())
            .isInstanceOf(CoreRequestExecutionException.class)
            .hasCause(breach);
        assertThat(windowReopens.get()).isZero();
      }

      // 3) Reopen failure returning 42501 / 42P01 after a transient 57P01 must stop retrying and fail hard.
      AtomicInteger reopenCalls = new AtomicInteger();
      ScriptedHandle lostHandle =
          new ScriptedHandle(
              schema,
              "run-hard-reopen",
              List.of(
                  Step.failRead(
                      new SQLException(
                          "FATAL: terminating connection due to administrator command", "57P01"))));
      try (RetryingWatermarkWindowRuntime<TestTransaction, ScriptedHandle> retrying =
          new RetryingWatermarkWindowRuntime<>(
              "PostgreSQL",
              new SimpleMeterRegistry(),
              lostHandle,
              Duration.ofMillis(1),
              () -> {
                reopenCalls.incrementAndGet();
                throw breach;
              })) {
        assertThatThrownBy(retrying::readPendingTransaction).isSameAs(breach);
        assertThat(reopenCalls.get())
            .as("Reopen hitting %s must fail immediately on attempt 1", breach.getSQLState())
            .isEqualTo(1);
      }
    }
  }

  private static RuntimeStateDumpRequestCoordinator<TestTransaction> coordinatorFor(
      TableSchema schema,
      WatermarkWindowRuntime<TestTransaction> runtime,
      SourceChunkReader chunkReader,
      H2RuntimeStateStore stateStore) {
    DefaultDumpWindowCoordinator<TestTransaction> dumpCoordinator =
        new DefaultDumpWindowCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            stateStore.dumpProgress(),
            stateStore.schemas(),
            chunkReader,
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(5),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);
    DefaultTargetedRepairCoordinator<TestTransaction> repairCoordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            chunkReader,
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(5),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);
    return new RuntimeStateDumpRequestCoordinator<>(
        "PostgreSQL",
        "postgres-source",
        stateStore.dumpRequests(),
        stateStore.schemas(),
        dumpCoordinator,
        repairCoordinator,
        () -> List.of(schema),
        10,
        NoopTap.INSTANCE);
  }

  private static Connection mockSlotQueryConnection(boolean active) throws Exception {
    Connection connection = mock(Connection.class);
    DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.getDatabaseMajorVersion()).thenReturn(17);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString("slot_name")).thenReturn("dblog_outage_slot");
    when(resultSet.getString("slot_type")).thenReturn("logical");
    when(resultSet.getString("database")).thenReturn("appdb");
    when(resultSet.getString("plugin")).thenReturn("pgoutput");
    when(resultSet.getBoolean("temporary")).thenReturn(false);
    when(resultSet.getBoolean("active")).thenReturn(active);
    when(resultSet.getBoolean("two_phase")).thenReturn(false);
    when(resultSet.getBoolean("failover")).thenReturn(false);
    when(resultSet.getString("restart_lsn")).thenReturn("0/16DA010");
    when(resultSet.getString("confirmed_flush_lsn")).thenReturn("0/16DA018");
    when(resultSet.getString("wal_status")).thenReturn("reserved");
    when(resultSet.getString("invalidation_reason")).thenReturn("");
    return connection;
  }

  private static TableSchema widgetsSchema() {
    return TableSchema.create(
        WIDGETS,
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, false)),
        Instant.parse("2026-04-18T00:00:00Z"));
  }

  private static TestTransaction tx(String id, long pk, String name) {
    ChangeEvent event =
        ChangeEventTestFixtures.fromRowMaps(
            WIDGETS,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", pk),
            null,
            Map.of("id", pk, "name", name),
            new OpaqueSourcePosition("lsn:" + id),
            id,
            null);
    return new TestTransaction(id, new OpaqueSourcePosition("lsn:" + id), List.of(event));
  }

  private static TestTransaction watermarkTx(String runId, String txId, String token) {
    ChangeEvent watermark =
        new ChangeEvent(
            WatermarkMetadata.tableIdFor("appdb"),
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

  private record Step(TestTransaction tx, SQLException failure) {
    private static Step tx(TestTransaction tx) {
      return new Step(tx, null);
    }

    private static Step failRead(SQLException failure) {
      return new Step(null, failure);
    }
  }

  private record OpenerStep(ScriptedHandle handle, SQLException failure) {
    private static OpenerStep open(ScriptedHandle handle) {
      return new OpenerStep(handle, null);
    }

    private static OpenerStep fail(SQLException failure) {
      return new OpenerStep(null, failure);
    }
  }

  private record TestTransaction(
      String transactionId, SourcePosition checkpointPosition, List<ChangeEvent> events)
      implements SourceTransaction<SourcePosition> {
    @Override
    public Instant commitTimestamp() {
      return Instant.parse("2026-04-18T00:00:00Z");
    }
  }

  private static final class ScriptedHandle implements WatermarkWindowRuntime<TestTransaction> {
    private final TableSchema schema;
    private final String runId;
    private final Deque<Step> steps;
    private final Deque<TestTransaction> windowQueue = new ArrayDeque<>();
    private final List<String> acknowledged = Collections.synchronizedList(new ArrayList<>());
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile SQLException failNextWindowCall;

    private ScriptedHandle(TableSchema schema, String runId, List<Step> steps) {
      this.schema = schema;
      this.runId = runId;
      this.steps = new ArrayDeque<>(steps);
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
      SQLException failure = failNextWindowCall;
      if (failure != null) {
        failNextWindowCall = null;
        throw failure;
      }
      WatermarkWindow window =
          new WatermarkWindow(
              new WatermarkToken("lw-" + runId), new WatermarkToken("hw-" + runId));
      T value = work.execute(boundReader(reader), window);
      windowQueue.addLast(watermarkTx(runId, "wm-lw-" + runId, window.low().value()));
      windowQueue.addLast(watermarkTx(runId, "wm-hw-" + runId, window.high().value()));
      return new WatermarkWindowResult<>(value, window);
    }

    @Override
    public Optional<TestTransaction> readPendingTransaction() throws SQLException {
      TestTransaction wm = windowQueue.pollFirst();
      if (wm != null) {
        return Optional.of(wm);
      }
      Step next = steps.pollFirst();
      if (next == null) {
        return Optional.empty();
      }
      if (next.failure != null) {
        throw next.failure;
      }
      return Optional.of(next.tx);
    }

    @Override
    public void acknowledge(TestTransaction transaction) {
      acknowledged.add(transaction.transactionId());
    }

    @Override
    public List<TableSchema> currentCapturedSchemas() {
      return List.of(schema);
    }

    @Override
    public String currentRunId() {
      return runId;
    }

    @Override
    public void close() {
      closed.set(true);
    }

    private static BoundChunkReader boundReader(SourceChunkReader reader) {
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
  }

  private static final class EmptyChunkReader implements SourceChunkReader {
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

  private static final class SingleChunkReader implements SourceChunkReader {
    private final List<ImmutableRowImage> rows;

    private SingleChunkReader(List<ImmutableRowImage> rows) {
      this.rows = List.copyOf(rows);
    }

    @Override
    public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(
        Connection connection, TableSchema schema) {
      return rows.isEmpty() ? Optional.empty() : Optional.of(schema.primaryKeyTupleFor(rows.getLast()));
    }

    @Override
    public Optional<Chunk> nextTableChunk(
        Connection connection,
        String jobId,
        TableSchema schema,
        PrimaryKeyTuple startAfterPrimaryKey,
        PrimaryKeyTuple stopAtPrimaryKey,
        int chunkSize) {
      if (rows.isEmpty() || startAfterPrimaryKey != null) {
        return Optional.empty();
      }
      return Optional.of(
          new Chunk(
              jobId,
              schema.tableId().displayName(),
              schema,
              startAfterPrimaryKey,
              rows,
              null,
              schema.primaryKeyTupleFor(rows.getLast()),
              true));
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
