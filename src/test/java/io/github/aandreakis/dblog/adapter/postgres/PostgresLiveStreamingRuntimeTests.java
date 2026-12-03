package io.github.aandreakis.dblog.adapter.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import io.github.aandreakis.dblog.adapter.api.HeartbeatMetadataWriter;
import io.github.aandreakis.dblog.adapter.api.WatermarkMetadataWriter;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresPgoutputStream;
import io.github.aandreakis.dblog.adapter.postgres.internal.FakePostgresVisibilityProbe;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresTransactionStreamingSession;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresVisibilityGuard;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.runtime.sql.SourceFlowControlSnapshot;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PostgresLiveStreamingRuntimeTests {
  @TempDir Path tempDir;

  @Test
  void exposesCheckpointAndFlowControlThroughPgoutputSession() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));
    RecordingStream stream = new RecordingStream();
    PostgresPgoutputTransaction transaction =
        new PostgresPgoutputTransaction(
            "tx-1",
            1L,
            PostgresLsn.parse("0/29"),
            PostgresLsn.parse("0/2A"),
            PostgresLsn.parse("0/2B"),
            PostgresLsn.parse("0/2B"),
            Instant.parse("2026-04-11T00:00:01Z"),
            List.of());

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("postgres-live-runtime"));
        Connection sqlConnection =
            DriverManager.getConnection("jdbc:h2:mem:postgres_live_runtime;DB_CLOSE_DELAY=-1");
        PostgresLiveStreamingRuntime runtime =
            new PostgresLiveStreamingRuntime(
                sqlConnection,
                mock(Connection.class),
                "sourceA",
                "slot_sourcea",
                new PostgresSourceCheckpointStore(stateStore),
                new WatermarkMetadataWriter() {
                  @Override
                  public void ensureMetadataTable(Connection connection) {}

                  @Override
                  public void writeWatermark(
                      Connection sqlConnection,
                      String runId,
                      io.github.aandreakis.dblog.core.model.WatermarkToken token) {}
                },
                new HeartbeatMetadataWriter() {
                  @Override
                  public void ensureHeartbeatTable(Connection connection) {}

                  @Override
                  public boolean writeHeartbeatIfDue(
                      Connection connection,
                      String runId,
                      String sourceStreamId,
                      Instant heartbeatTime,
                      java.time.Duration minimumInterval) {
                    return false;
                  }
                },
                new PostgresTransactionStreamingSession(
                    "appdb",
                    "test-run",
                    "slot_sourcea",
                    "sourceA",
                    List.of(schema),
                    stream,
                    new PostgresSourceCheckpointStore(stateStore)),
                new PostgresVisibilityGuard(new FakePostgresVisibilityProbe(), Duration.ofSeconds(10)),
                NoopTap.INSTANCE)) {

      runtime.acknowledge(transaction);

      assertThat(runtime.lastAcknowledgedCheckpointDisplayValue()).isEqualTo("0/2B");
      assertThat(runtime.sourceFlowControlSnapshot().mode())
          .isEqualTo(SourceFlowControlSnapshot.Mode.DIRECT_POLL);
      assertThat(runtime.capturedTableCount()).isEqualTo(1);
      assertThat(stream.appliedLsn).isEqualTo(PostgresLsn.parse("0/2B"));
      assertThat(stream.flushedLsn).isEqualTo(PostgresLsn.parse("0/2B"));
    }
  }

  @Test
  void cachesMetadataInitializationAndSkipsHeartbeatWritesUntilDue() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("postgres-live-runtime-heartbeat"));
        Connection sqlConnection =
            DriverManager.getConnection("jdbc:h2:mem:postgres_live_runtime_heartbeat;DB_CLOSE_DELAY=-1")) {
      PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);
      RecordingWatermarkWriter watermarkWriter = new RecordingWatermarkWriter();
      RecordingHeartbeatWriter heartbeatWriter = new RecordingHeartbeatWriter(true);
      try (PostgresLiveStreamingRuntime runtime =
          new PostgresLiveStreamingRuntime(
              sqlConnection,
              mock(Connection.class),
              "sourceA",
              "slot_sourcea",
              checkpointStore,
              watermarkWriter,
              heartbeatWriter,
              new PostgresTransactionStreamingSession(
                  "appdb",
                  "test-run",
                  "slot_sourcea",
                  "sourceA",
                  List.of(schema),
                  new RecordingStream(),
                  checkpointStore),
              new PostgresVisibilityGuard(new FakePostgresVisibilityProbe(), Duration.ofSeconds(10)),
              NoopTap.INSTANCE)) {
      runtime.executeWithinWatermarkWindow((connection, window) -> "ok");
      assertThat(runtime.emitHeartbeatIfDue(Instant.parse("2026-04-11T00:00:05Z"), Duration.ofSeconds(5)))
          .isTrue();
      assertThat(runtime.emitHeartbeatIfDue(Instant.parse("2026-04-11T00:00:09Z"), Duration.ofSeconds(5)))
          .isFalse();
      assertThat(runtime.emitHeartbeatIfDue(Instant.parse("2026-04-11T00:00:10Z"), Duration.ofSeconds(5)))
          .isTrue();

      assertThat(watermarkWriter.ensureCalls).isEqualTo(1);
      assertThat(heartbeatWriter.ensureCalls).isEqualTo(1);
      assertThat(watermarkWriter.tokens).hasSize(2);
      assertThat(heartbeatWriter.writeCalls).isEqualTo(2);
      }
    }
  }

  @Test
  void sendsKeepaliveStatusAroundChunkReadsWithoutAdvancingConfirmedFlushLsn() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));
    RecordingStream stream = new RecordingStream();
    PostgresPgoutputTransaction transaction =
        new PostgresPgoutputTransaction(
            "tx-1",
            1L,
            PostgresLsn.parse("0/29"),
            PostgresLsn.parse("0/2A"),
            PostgresLsn.parse("0/2B"),
            PostgresLsn.parse("0/2B"),
            Instant.parse("2026-04-11T00:00:01Z"),
            List.of());

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("postgres-live-runtime-keepalive"));
        Connection sqlConnection =
            DriverManager.getConnection(
                "jdbc:h2:mem:postgres_live_runtime_keepalive;DB_CLOSE_DELAY=-1");
        PostgresLiveStreamingRuntime runtime =
            new PostgresLiveStreamingRuntime(
                sqlConnection,
                mock(Connection.class),
                "sourceA",
                "slot_sourcea",
                new PostgresSourceCheckpointStore(stateStore),
                new RecordingWatermarkWriter(),
                new RecordingHeartbeatWriter(false),
                new PostgresTransactionStreamingSession(
                    "appdb",
                    "test-run",
                    "slot_sourcea",
                    "sourceA",
                    List.of(schema),
                    stream,
                    new PostgresSourceCheckpointStore(stateStore)),
                new PostgresVisibilityGuard(new FakePostgresVisibilityProbe(), Duration.ofSeconds(10)),
                NoopTap.INSTANCE)) {

      runtime.acknowledge(transaction);
      int setFlushedBefore = stream.setFlushedCalls.get();
      int setAppliedBefore = stream.setAppliedCalls.get();
      int keepalivesBefore = stream.forceUpdateStatusCalls.get();

      runtime.executeWithinWatermarkWindow((connection, window) -> "window-ok");
      assertThat(stream.forceUpdateStatusCalls.get()).isGreaterThan(keepalivesBefore);
      assertThat(stream.setFlushedCalls.get()).isEqualTo(setFlushedBefore);
      assertThat(stream.setAppliedCalls.get()).isEqualTo(setAppliedBefore);
      assertThat(stream.flushedLsn).isEqualTo(PostgresLsn.parse("0/2B"));
      assertThat(stream.appliedLsn).isEqualTo(PostgresLsn.parse("0/2B"));

      int keepalivesBeforeChunkRead = stream.forceUpdateStatusCalls.get();
      runtime.executeChunkRead(
          schema.tableId(),
          mock(io.github.aandreakis.dblog.adapter.api.SourceChunkReader.class),
          reader -> "chunk-ok");
      assertThat(stream.forceUpdateStatusCalls.get()).isGreaterThan(keepalivesBeforeChunkRead);
      assertThat(stream.setFlushedCalls.get()).isEqualTo(setFlushedBefore);
      assertThat(stream.setAppliedCalls.get()).isEqualTo(setAppliedBefore);
    }
  }

  @Test
  void sendsPeriodicKeepalivesDuringSlowChunkReadWithoutAdvancingFlushLsn() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));
    java.util.concurrent.CountDownLatch threeKeepalives = new java.util.concurrent.CountDownLatch(3);
    RecordingStream stream = new RecordingStream(threeKeepalives);
    PostgresPgoutputTransaction transaction =
        new PostgresPgoutputTransaction(
            "tx-1",
            1L,
            PostgresLsn.parse("0/29"),
            PostgresLsn.parse("0/2A"),
            PostgresLsn.parse("0/2B"),
            PostgresLsn.parse("0/2B"),
            Instant.parse("2026-04-11T00:00:01Z"),
            List.of());

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("postgres-live-runtime-slow-chunk"));
        Connection sqlConnection =
            DriverManager.getConnection(
                "jdbc:h2:mem:postgres_live_runtime_slow_chunk;DB_CLOSE_DELAY=-1");
        PostgresLiveStreamingRuntime runtime =
            new PostgresLiveStreamingRuntime(
                "run-slow",
                sqlConnection,
                mock(Connection.class),
                "sourceA",
                "slot_sourcea",
                new PostgresSourceCheckpointStore(stateStore),
                new RecordingWatermarkWriter(),
                new RecordingHeartbeatWriter(false),
                new PostgresTransactionStreamingSession(
                    "appdb",
                    "run-slow",
                    "slot_sourcea",
                    "sourceA",
                    List.of(schema),
                    stream,
                    new PostgresSourceCheckpointStore(stateStore)),
                new PostgresVisibilityGuard(new FakePostgresVisibilityProbe(), Duration.ofSeconds(10)),
                NoopTap.INSTANCE,
                Duration.ofMillis(15))) {

      runtime.acknowledge(transaction);
      int setFlushedBefore = stream.setFlushedCalls.get();
      int setAppliedBefore = stream.setAppliedCalls.get();

      runtime.executeWithinWatermarkWindow(
          (connection, window) -> {
            try {
              assertThat(threeKeepalives.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new AssertionError("Interrupted waiting for keepalives", interrupted);
            }
            return "slow-chunk-ok";
          });

      assertThat(stream.forceUpdateStatusCalls.get()).isGreaterThanOrEqualTo(3);
      assertThat(stream.setFlushedCalls.get()).isEqualTo(setFlushedBefore);
      assertThat(stream.setAppliedCalls.get()).isEqualTo(setAppliedBefore);
      assertThat(stream.flushedLsn).isEqualTo(PostgresLsn.parse("0/2B"));
      assertThat(stream.appliedLsn).isEqualTo(PostgresLsn.parse("0/2B"));
    }
  }

  @Test
  void preservesPrimarySqlExceptionWhenPostWorkKeepaliveThrowsAndStopsKeepaliveThreadCleanly()
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));
    java.util.concurrent.CountDownLatch backgroundTickObserved =
        new java.util.concurrent.CountDownLatch(2);
    java.util.concurrent.atomic.AtomicBoolean throwRuntimeOnCallerForceUpdate =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    Thread callerThread = Thread.currentThread();
    RecordingStream stream =
        new RecordingStream(
            backgroundTickObserved, callerThread, throwRuntimeOnCallerForceUpdate, null);
    SQLException primaryFailure = new SQLException("chunk read query failed", "08006");

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("postgres-live-runtime-keepalive-exc"));
        Connection sqlConnection =
            DriverManager.getConnection(
                "jdbc:h2:mem:postgres_live_runtime_keepalive_exc;DB_CLOSE_DELAY=-1");
        PostgresLiveStreamingRuntime runtime =
            new PostgresLiveStreamingRuntime(
                "run-exc",
                sqlConnection,
                mock(Connection.class),
                "sourceA",
                "slot_sourcea",
                new PostgresSourceCheckpointStore(stateStore),
                new RecordingWatermarkWriter(),
                new RecordingHeartbeatWriter(false),
                new PostgresTransactionStreamingSession(
                    "appdb",
                    "run-exc",
                    "slot_sourcea",
                    "sourceA",
                    List.of(schema),
                    stream,
                    new PostgresSourceCheckpointStore(stateStore)),
                new PostgresVisibilityGuard(new FakePostgresVisibilityProbe(), Duration.ofSeconds(10)),
                NoopTap.INSTANCE,
                Duration.ofMillis(10))) {

      assertThatThrownBy(
              () ->
                  runtime.executeWithinWatermarkWindow(
                      (connection, window) -> {
                        try {
                          assertThat(
                                  backgroundTickObserved.await(
                                      2, java.util.concurrent.TimeUnit.SECONDS))
                              .isTrue();
                        } catch (InterruptedException interrupted) {
                          Thread.currentThread().interrupt();
                          throw new AssertionError(interrupted);
                        }
                        throwRuntimeOnCallerForceUpdate.set(true);
                        throw primaryFailure;
                      }))
          .isSameAs(primaryFailure);

      assertThat(primaryFailure.getSuppressed()).hasSize(1);
      assertThat(primaryFailure.getSuppressed()[0])
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("post-work keepalive runtime boom");

      int callsImmediatelyAfterReturn = stream.forceUpdateStatusCalls.get();
      Thread.sleep(60L);
      assertThat(stream.forceUpdateStatusCalls.get()).isEqualTo(callsImmediatelyAfterReturn);
      throwRuntimeOnCallerForceUpdate.set(false);
    }
  }

  @Test
  void skipsPostWorkKeepaliveWhenBackgroundKeepaliveTickAlreadyFailed() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));
    java.util.concurrent.CountDownLatch secondCallSeen = new java.util.concurrent.CountDownLatch(2);
    java.util.concurrent.atomic.AtomicBoolean failSecondAndLaterWithSql =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    RecordingStream stream =
        new RecordingStream(secondCallSeen, null, null, failSecondAndLaterWithSql);

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("postgres-live-runtime-keepalive-unhealthy"));
        Connection sqlConnection =
            DriverManager.getConnection(
                "jdbc:h2:mem:postgres_live_runtime_keepalive_unhealthy;DB_CLOSE_DELAY=-1");
        PostgresLiveStreamingRuntime runtime =
            new PostgresLiveStreamingRuntime(
                "run-unhealthy",
                sqlConnection,
                mock(Connection.class),
                "sourceA",
                "slot_sourcea",
                new PostgresSourceCheckpointStore(stateStore),
                new RecordingWatermarkWriter(),
                new RecordingHeartbeatWriter(false),
                new PostgresTransactionStreamingSession(
                    "appdb",
                    "run-unhealthy",
                    "slot_sourcea",
                    "sourceA",
                    List.of(schema),
                    stream,
                    new PostgresSourceCheckpointStore(stateStore)),
                new PostgresVisibilityGuard(new FakePostgresVisibilityProbe(), Duration.ofSeconds(10)),
                NoopTap.INSTANCE,
                Duration.ofMillis(10))) {

      runtime.executeWithinWatermarkWindow(
          (connection, window) -> {
            try {
              assertThat(secondCallSeen.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
              // Allow the failing background tick to finish exiting cleanly.
              Thread.sleep(25L);
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new AssertionError(interrupted);
            }
            return "ok";
          });

      // Call 1 = pre-work (ok), call 2 = background tick (failed with SQLException -> marks unhealthy);
      // post-work keepalive must NOT be invoked a 3rd time.
      assertThat(stream.forceUpdateStatusCalls.get()).isEqualTo(2);
    }
  }

  private static final class RecordingWatermarkWriter implements WatermarkMetadataWriter {
    private int ensureCalls;
    private final List<io.github.aandreakis.dblog.core.model.WatermarkToken> tokens = new ArrayList<>();

    @Override
    public void ensureMetadataTable(Connection connection) {
      ensureCalls++;
    }

    @Override
    public void writeWatermark(
        Connection sqlConnection,
        String runId,
        io.github.aandreakis.dblog.core.model.WatermarkToken token) {
      tokens.add(token);
    }
  }

  private static final class RecordingHeartbeatWriter implements HeartbeatMetadataWriter {
    private final boolean result;
    private int ensureCalls;
    private int writeCalls;

    private RecordingHeartbeatWriter(boolean result) {
      this.result = result;
    }

    @Override
    public void ensureHeartbeatTable(Connection connection) {
      ensureCalls++;
    }

    @Override
    public boolean writeHeartbeatIfDue(
        Connection connection,
        String runId,
        String sourceStreamId,
        Instant heartbeatTime,
        Duration minimumInterval) {
      writeCalls++;
      return result;
    }
  }

  private static final class RecordingStream implements PostgresPgoutputStream {
    private final java.util.concurrent.CountDownLatch keepaliveLatch;
    private final Thread runtimeThrowThread;
    private final java.util.concurrent.atomic.AtomicBoolean throwRuntimeOnForceUpdate;
    private final java.util.concurrent.atomic.AtomicBoolean failSecondAndLaterWithSql;
    private volatile PostgresLsn appliedLsn;
    private volatile PostgresLsn flushedLsn;
    private final java.util.concurrent.atomic.AtomicInteger setAppliedCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    private final java.util.concurrent.atomic.AtomicInteger setFlushedCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    private final java.util.concurrent.atomic.AtomicInteger forceUpdateStatusCalls =
        new java.util.concurrent.atomic.AtomicInteger();

    private RecordingStream() {
      this(null, null, null, null);
    }

    private RecordingStream(java.util.concurrent.CountDownLatch keepaliveLatch) {
      this(keepaliveLatch, null, null, null);
    }

    private RecordingStream(
        java.util.concurrent.CountDownLatch keepaliveLatch,
        Thread runtimeThrowThread,
        java.util.concurrent.atomic.AtomicBoolean throwRuntimeOnForceUpdate,
        java.util.concurrent.atomic.AtomicBoolean failSecondAndLaterWithSql) {
      this.keepaliveLatch = keepaliveLatch;
      this.runtimeThrowThread = runtimeThrowThread;
      this.throwRuntimeOnForceUpdate = throwRuntimeOnForceUpdate;
      this.failSecondAndLaterWithSql = failSecondAndLaterWithSql;
    }

    @Override
    public java.util.Optional<java.nio.ByteBuffer> readPending() {
      return java.util.Optional.empty();
    }

    @Override
    public java.util.Optional<PostgresLsn> lastReceiveLsn() {
      return java.util.Optional.empty();
    }

    @Override
    public void setAppliedLsn(PostgresLsn lsn) {
      appliedLsn = lsn;
      setAppliedCalls.incrementAndGet();
    }

    @Override
    public void setFlushedLsn(PostgresLsn lsn) {
      flushedLsn = lsn;
      setFlushedCalls.incrementAndGet();
    }

    @Override
    public void forceUpdateStatus() throws SQLException {
      int callNumber = forceUpdateStatusCalls.incrementAndGet();
      if (keepaliveLatch != null) {
        keepaliveLatch.countDown();
      }
      if (throwRuntimeOnForceUpdate != null
          && throwRuntimeOnForceUpdate.get()
          && (runtimeThrowThread == null || Thread.currentThread() == runtimeThrowThread)) {
        throw new IllegalStateException("post-work keepalive runtime boom");
      }
      if (failSecondAndLaterWithSql != null
          && failSecondAndLaterWithSql.get()
          && callNumber >= 2) {
        throw new SQLException("walsender keepalive failed", "08006");
      }
    }

    @Override
    public void close() {}
  }
}
