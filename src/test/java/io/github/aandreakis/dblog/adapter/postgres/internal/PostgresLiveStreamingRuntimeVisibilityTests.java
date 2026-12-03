package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.adapter.api.HeartbeatMetadataWriter;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceVisibilityPendingException;
import io.github.aandreakis.dblog.adapter.api.WatermarkMetadataWriter;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLiveStreamingRuntime;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.adapter.postgres.PostgresPgoutputTransaction;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceCheckpointStore;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Set;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

/**
 * Commit-visibility check wired into {@link PostgresLiveStreamingRuntime}: what is tracked, when a
 * dump or repair read may run, and that a failed check reads neither the source table nor the log.
 */
class PostgresLiveStreamingRuntimeVisibilityTests {
  private static final Instant TX_TIME = Instant.parse("2026-10-06T00:00:00Z");
  private static final String RUN_ID = "visibility-run";
  private static final int WIDGETS = 7;
  private static final int WATERMARKS = 8;

  @TempDir Path tempDir;

  private H2RuntimeStateStore stateStore;
  private Connection sqlConnection;
  private QueueStream stream;
  private FakePostgresVisibilityProbe probe;
  private RecordingWatermarkWriter watermarkWriter;
  private RecordingHeartbeatWriter heartbeatWriter;
  private long clockNanos;
  private PostgresVisibilityGuard guard;
  private PostgresLiveStreamingRuntime runtime;

  @BeforeEach
  void setUp() throws Exception {
    stateStore = new H2RuntimeStateStore(tempDir.resolve("visibility-runtime"));
    sqlConnection =
        DriverManager.getConnection("jdbc:h2:mem:pg_visibility_runtime;DB_CLOSE_DELAY=-1");
    stream = new QueueStream();
    probe = new FakePostgresVisibilityProbe();
    watermarkWriter = new RecordingWatermarkWriter();
    heartbeatWriter = new RecordingHeartbeatWriter();
    runtime = newRuntime();
    stream.add(
        PostgresPgoutputDecoderTestsHelper.relation(
            WIDGETS,
            "public",
            "widgets",
            'f',
            new PostgresPgoutputDecoderTestsHelper.RelationColumnSpec("id", true, 20),
            new PostgresPgoutputDecoderTestsHelper.RelationColumnSpec("name", false, 25)),
        PostgresPgoutputDecoderTestsHelper.relation(
            WATERMARKS,
            WatermarkMetadata.SCHEMA_NAME,
            WatermarkMetadata.TABLE_NAME,
            'f',
            new PostgresPgoutputDecoderTestsHelper.RelationColumnSpec("id", true, 20),
            new PostgresPgoutputDecoderTestsHelper.RelationColumnSpec("run_id", false, 25),
            new PostgresPgoutputDecoderTestsHelper.RelationColumnSpec("token", false, 25)));
  }

  @AfterEach
  void tearDown() throws Exception {
    sqlConnection.close();
    stateStore.close();
  }

  @Test
  void tracksProcessedTransactionsWithRowChangesOnly() throws Exception {
    stream.add(rowChangeTransaction(42, "1"));
    stream.add(watermarkOnlyTransaction(43, "own-token"));

    assertThat(runtime.readPendingTransaction()).isPresent();
    assertThat(runtime.readPendingTransaction()).isPresent();

    assertThat(runtime.unconfirmedTransactionCount()).isEqualTo(1);
  }

  @Test
  void beginIdAboveTwoToThe31IsTrackedUnsignedAndKeepsItsSignedDisplayId() throws Exception {
    stream.add(rowChangeTransaction(-16, "1"));

    PostgresPgoutputTransaction transaction = runtime.readPendingTransaction().orElseThrow();

    assertThat(transaction.transactionId()).isEqualTo("-16");
    assertThat(transaction.transactionXid()).isEqualTo((1L << 32) - 16);
    long xmax = (1L << 32) - 10;
    probe.snapshots((xmax - 10) + ":" + xmax + ":" + ((1L << 32) - 16), xmax + ":" + xmax + ":");
    runtime.executeWithinWatermarkWindow((connection, window) -> "read");
    assertThat(runtime.unconfirmedTransactionCount()).isZero();
  }

  @Test
  void windowWithNothingUnconfirmedUsesThePlainLowWatermarkWrite() throws Exception {
    AtomicBoolean read = new AtomicBoolean();

    runtime.executeWithinWatermarkWindow((connection, window) -> read.getAndSet(true));

    assertThat(read).isTrue();
    assertThat(probe.calls).containsExactly("wal_sender_timeout", "snapshot", "writers");
    assertThat(watermarkWriter.tokens).hasSize(2);
  }

  @Test
  void windowChecksTheLowWatermarkSnapshotBeforeReading() throws Exception {
    stream.add(rowChangeTransaction(42, "1"));
    runtime.readPendingTransaction().orElseThrow();
    // The capture's snapshot shows 42 still in progress; the low watermark's own snapshot shows it
    // finished.
    probe.snapshots("42:43:42", "43:43:");
    List<String> order = new ArrayList<>();

    runtime.executeWithinWatermarkWindow(
        (connection, window) -> {
          order.add("read after " + probe.calls);
          return null;
        });

    assertThat(order).hasSize(1);
    assertThat(order.getFirst())
        .startsWith("read after [wal_sender_timeout, snapshot, writers, watermark-with-snapshot:")
        .endsWith("]");
    assertThat(watermarkWriter.tokens).as("only the high watermark uses the plain write").hasSize(1);
    assertThat(runtime.unconfirmedTransactionCount()).isZero();
  }

  @Test
  void failedCheckThrowsBeforeTheReadWithoutReadingTheLog() throws Exception {
    stream.add(rowChangeTransaction(42, "1"));
    runtime.readPendingTransaction().orElseThrow();
    probe.idleSnapshot = "42:43:42";
    stream.add(rowChangeTransaction(44, "2")); // committed later; must stay unread
    int readsBefore = stream.reads;
    AtomicBoolean read = new AtomicBoolean();

    assertThatThrownBy(
            () -> runtime.executeWithinWatermarkWindow((connection, window) -> read.getAndSet(true)))
        .isInstanceOf(SourceVisibilityPendingException.class)
        .hasMessageContaining("42");

    assertThat(read).as("no chunk read").isFalse();
    assertThat(watermarkWriter.tokens).as("no high watermark").isEmpty();
    assertThat(probe.count("watermark-with-snapshot"))
        .as("the low watermark was written and stays behind as an orphan token")
        .isEqualTo(1);
    assertThat(stream.reads).as("no log read during the check").isEqualTo(readsBefore);
    assertThat(stream.pending()).isEqualTo(3);
    assertThat(stream.forceUpdateStatusCount)
        .as("visibility wait sends replication keepalive without reading the log")
        .isGreaterThan(0);
    assertThat(stream.flushedLsn).isNull();
    assertThat(stream.appliedLsn).isNull();
  }

  @Test
  void chunkReadOutsideAWindowRunsOnlyAfterTheCheck() throws Exception {
    stream.add(rowChangeTransaction(42, "1"));
    runtime.readPendingTransaction().orElseThrow();
    probe.idleSnapshot = "42:43:42";
    SourceChunkReader chunkReader = Mockito.mock(SourceChunkReader.class);
    AtomicBoolean read = new AtomicBoolean();

    assertThatThrownBy(
            () -> runtime.executeChunkRead(WIDGETS_TABLE, chunkReader, reader -> read.getAndSet(true)))
        .isInstanceOf(SourceVisibilityPendingException.class);
    assertThat(read).isFalse();

    probe.idleSnapshot = "43:43:";
    runtime.executeChunkRead(WIDGETS_TABLE, chunkReader, reader -> read.getAndSet(true));
    assertThat(read).isTrue();
  }

  @Test
  void readsOfAnotherTableDoNotWaitForATransactionThatChangedWidgets() throws Exception {
    stream.add(rowChangeTransaction(42, "1"));
    runtime.readPendingTransaction().orElseThrow();
    probe.idleSnapshot = "42:43:42";
    SourceChunkReader chunkReader = Mockito.mock(SourceChunkReader.class);
    AtomicBoolean read = new AtomicBoolean();

    runtime.executeChunkRead(GADGETS_TABLE, chunkReader, reader -> read.getAndSet(true));
    assertThat(read).as("the read of gadgets ran while 42 on widgets is invisible").isTrue();

    probe.calls.clear();
    runtime.executeChunkReadInWatermarkWindow(GADGETS_TABLE, chunkReader, (reader, window) -> null);
    assertThat(probe.count("watermark-with-snapshot"))
        .as("nothing to wait for: the plain low watermark write")
        .isZero();
    assertThat(runtime.unconfirmedTransactionCount()).as("42 is still tracked for widgets").isEqualTo(1);

    assertThatThrownBy(
            () ->
                runtime.executeChunkReadInWatermarkWindow(
                    WIDGETS_TABLE, chunkReader, (reader, window) -> null))
        .isInstanceOf(SourceVisibilityPendingException.class)
        .hasMessageContaining("42");
  }

  @Test
  void theCaptureTracksRunningWritersWithTheirTables() throws Exception {
    probe.snapshots("70:80:77,78");
    probe.writers.put(77L, Set.of(WIDGETS_TABLE));
    probe.writers.put(78L, Set.of(GADGETS_TABLE));
    SourceChunkReader chunkReader = Mockito.mock(SourceChunkReader.class);
    probe.idleSnapshot = "70:80:77,78";

    runtime.executeChunkRead(THINGS_TABLE, chunkReader, reader -> null);

    assertThat(runtime.unconfirmedTransactionCount()).isEqualTo(2);
    assertThatThrownBy(() -> runtime.executeChunkRead(WIDGETS_TABLE, chunkReader, reader -> null))
        .isInstanceOf(SourceVisibilityPendingException.class)
        .hasMessageContaining("77")
        .hasMessageNotContaining("78");
  }

  @Test
  void captureRunsOncePerRuntimeInstance() throws Exception {
    runtime.executeWithinWatermarkWindow((connection, window) -> null);
    runtime.executeChunkRead(WIDGETS_TABLE, Mockito.mock(SourceChunkReader.class), reader -> null);
    runtime.executeWithinWatermarkWindow((connection, window) -> null);
    assertThat(probe.count("writers")).isEqualTo(1);

    PostgresLiveStreamingRuntime reopened = newRuntime();
    reopened.executeWithinWatermarkWindow((connection, window) -> null);
    assertThat(probe.count("writers")).isEqualTo(2);
  }

  @Test
  void transactionHalfReceivedAtWindowStartIsNotTracked() throws Exception {
    stream.add(
        PostgresPgoutputDecoderTestsHelper.begin("0/100", TX_TIME, 50),
        PostgresPgoutputDecoderTestsHelper.insert(WIDGETS, "5", "half"));

    assertThat(runtime.readPendingTransaction()).isEmpty();
    assertThat(runtime.unconfirmedTransactionCount()).isZero();

    runtime.executeWithinWatermarkWindow((connection, window) -> null);
    assertThat(probe.count("watermark-with-snapshot")).isZero();

    stream.add(PostgresPgoutputDecoderTestsHelper.commit("0/108", "0/110", TX_TIME, 0));
    PostgresPgoutputTransaction completed = runtime.readPendingTransaction().orElseThrow();
    assertThat(completed.transactionXid()).isEqualTo(50);
    assertThat(runtime.unconfirmedTransactionCount()).isEqualTo(1);
  }

  @Test
  void heartbeatWritePrunesTheSetOnlyWhenWrittenAndNotEmpty() throws Exception {
    runtime.emitHeartbeatIfDue(TX_TIME, Duration.ofSeconds(5));
    assertThat(probe.count("snapshot")).as("empty set: no query").isZero();

    stream.add(rowChangeTransaction(42, "1"));
    runtime.readPendingTransaction().orElseThrow();
    heartbeatWriter.result = false;
    runtime.emitHeartbeatIfDue(TX_TIME.plusSeconds(10), Duration.ofSeconds(5));
    assertThat(probe.count("snapshot")).as("heartbeat not written: no query").isZero();

    heartbeatWriter.result = true;
    probe.snapshots("43:43:");
    runtime.emitHeartbeatIfDue(TX_TIME.plusSeconds(20), Duration.ofSeconds(5));
    assertThat(probe.count("snapshot")).isEqualTo(1);
    assertThat(runtime.unconfirmedTransactionCount()).isZero();
  }

  @Test
  void aWindowWithNothingTrackedResetsTheFailureCountOfEarlierChecks() throws Exception {
    stream.add(rowChangeTransaction(42, "1"));
    runtime.readPendingTransaction().orElseThrow();
    probe.idleSnapshot = "42:43:42";
    assertThatThrownBy(() -> runtime.executeWithinWatermarkWindow((connection, window) -> null))
        .isInstanceOf(SourceVisibilityPendingException.class);
    assertThat(guard.consecutiveFailedChecks()).isEqualTo(1);

    // A heartbeat write prunes the set to empty, so the next window takes the plain path.
    probe.idleSnapshot = "43:43:";
    runtime.emitHeartbeatIfDue(TX_TIME, Duration.ofSeconds(5));
    assertThat(runtime.unconfirmedTransactionCount()).isZero();
    runtime.executeWithinWatermarkWindow((connection, window) -> null);

    assertThat(guard.consecutiveFailedChecks())
        .as("a passing window resets the budget of later checks")
        .isZero();
  }

  @Test
  void acknowledgementMapsTrackedIdsWhileTheSlotStillProtectsThem() throws Exception {
    stream.add(rowChangeTransaction(-16, "1")); // unsigned id 2^32 - 16
    PostgresPgoutputTransaction transaction = runtime.readPendingTransaction().orElseThrow();
    long epoch1 = 1L << 32;
    probe.snapshots((epoch1 - 16) + ":" + (epoch1 + 10) + ":" + (epoch1 - 16));

    runtime.acknowledge(transaction);

    assertThat(probe.count("snapshot")).as("no snapshot yet: one is taken").isEqualTo(1);
    assertThat(guard.trackedIds()).containsExactly(epoch1 - 16);
  }

  @Test
  void acknowledgePersistsLocalCheckpointBeforeVisibilityMappingAndWithholdsSlotFeedbackOnFailure()
      throws Exception {
    PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);
    checkpointStore.save("sourceA", PostgresLsn.parse("0/100"));
    stream.add(
        PostgresPgoutputDecoderTestsHelper.begin("0/4F0", TX_TIME, 120),
        PostgresPgoutputDecoderTestsHelper.insert(WIDGETS, "999", "row-999"),
        PostgresPgoutputDecoderTestsHelper.commit("0/4F8", "0/500", TX_TIME, 0));
    PostgresPgoutputTransaction transaction = runtime.readPendingTransaction().orElseThrow();
    assertThat(transaction.checkpointLsn()).isEqualTo(PostgresLsn.parse("0/500"));

    AtomicBoolean checkpointSavedBeforeSnapshot = new AtomicBoolean(false);
    AtomicBoolean slotFeedbackWithheldBeforeSnapshot = new AtomicBoolean(false);
    probe.onSnapshot =
        () -> {
          checkpointSavedBeforeSnapshot.set(
              checkpointStore.load("sourceA").equals(Optional.of(PostgresLsn.parse("0/500"))));
          slotFeedbackWithheldBeforeSnapshot.set(
              stream.appliedLsn == null && stream.flushedLsn == null);
        };
    probe.snapshotFailure = new java.sql.SQLException("connection reset during mapping", "08006");

    assertThatThrownBy(() -> runtime.acknowledge(transaction))
        .isInstanceOf(java.sql.SQLException.class)
        .hasMessageContaining("connection reset during mapping");

    assertThat(checkpointSavedBeforeSnapshot.get())
        .as("local durable checkpoint must be saved before visibility mapping runs")
        .isTrue();
    assertThat(slotFeedbackWithheldBeforeSnapshot.get())
        .as("replication slot feedback must not run before visibility mapping succeeds")
        .isTrue();
    assertThat(checkpointStore.load("sourceA")).contains(PostgresLsn.parse("0/500"));
    assertThat(stream.appliedLsn).isNull();
    assertThat(stream.flushedLsn).isNull();

    // Once visibility mapping succeeds, slot feedback advances to the durable checkpoint.
    probe.snapshotFailure = null;
    probe.snapshots("121:121:");
    runtime.acknowledge(transaction);
    assertThat(stream.appliedLsn).isEqualTo(PostgresLsn.parse("0/500"));
    assertThat(stream.flushedLsn).isEqualTo(PostgresLsn.parse("0/500"));
  }

  @Test
  void bindToRegistersTheVisibilityMeters() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();

    runtime.bindTo(registry);
    stream.add(rowChangeTransaction(42, "1"));
    runtime.readPendingTransaction().orElseThrow();

    assertThat(registry.get("dblog.runtime.source_visibility.unconfirmed_transactions").gauge().value())
        .isEqualTo(1.0d);
    assertThat(registry.find("dblog.runtime.source_visibility.check.failures.total").counter())
        .isNotNull();
    assertThat(registry.find("dblog.runtime.source_visibility.check.duration").timer()).isNotNull();
  }

  private PostgresLiveStreamingRuntime newRuntime() {
    PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);
    return new PostgresLiveStreamingRuntime(
        RUN_ID,
        sqlConnection,
        Mockito.mock(Connection.class),
        "sourceA",
        "slot_sourcea",
        checkpointStore,
        watermarkWriter,
        heartbeatWriter,
        new PostgresTransactionStreamingSession(
            "appdb", RUN_ID, "slot_sourcea", "sourceA", List.of(widgetSchema()), stream, checkpointStore),
        guard =
            new PostgresVisibilityGuard(
                probe, Duration.ofSeconds(10), () -> clockNanos, nanos -> clockNanos += nanos),
        NoopTap.INSTANCE);
  }

  private static byte[][] rowChangeTransaction(int xid, String id) throws Exception {
    return new byte[][] {
      PostgresPgoutputDecoderTestsHelper.begin("0/10", TX_TIME, xid),
      PostgresPgoutputDecoderTestsHelper.insert(WIDGETS, id, "row-" + id),
      PostgresPgoutputDecoderTestsHelper.commit("0/18", "0/20", TX_TIME, 0)
    };
  }

  private static byte[][] watermarkOnlyTransaction(int xid, String token) throws Exception {
    return new byte[][] {
      PostgresPgoutputDecoderTestsHelper.begin("0/30", TX_TIME, xid),
      PostgresPgoutputDecoderTestsHelper.insert(WATERMARKS, "1", RUN_ID, token),
      PostgresPgoutputDecoderTestsHelper.commit("0/38", "0/40", TX_TIME, 0)
    };
  }

  private static final TableId WIDGETS_TABLE = new TableId("appdb", "public", "widgets");
  private static final TableId GADGETS_TABLE = new TableId("appdb", "public", "gadgets");
  private static final TableId THINGS_TABLE = new TableId("appdb", "public", "things");

  private static TableSchema widgetSchema() {
    return TableSchema.create(
        WIDGETS_TABLE,
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
        TX_TIME);
  }

  private static final class QueueStream implements PostgresPgoutputStream {
    private final Deque<byte[]> messages = new ArrayDeque<>();
    private int reads;
    private int forceUpdateStatusCount;
    private PostgresLsn appliedLsn;
    private PostgresLsn flushedLsn;

    void add(byte[]... added) {
      messages.addAll(List.of(added));
    }

    int pending() {
      return messages.size();
    }

    @Override
    public Optional<ByteBuffer> readPending() {
      reads++;
      byte[] message = messages.pollFirst();
      return message == null ? Optional.empty() : Optional.of(ByteBuffer.wrap(message));
    }

    @Override
    public Optional<PostgresLsn> lastReceiveLsn() {
      return Optional.empty();
    }

    @Override
    public void setAppliedLsn(PostgresLsn lsn) {
      appliedLsn = lsn;
    }

    @Override
    public void setFlushedLsn(PostgresLsn lsn) {
      flushedLsn = lsn;
    }

    @Override
    public void forceUpdateStatus() {
      forceUpdateStatusCount++;
    }

    @Override
    public void close() {}
  }

  private static final class RecordingWatermarkWriter implements WatermarkMetadataWriter {
    private final List<WatermarkToken> tokens = new ArrayList<>();

    @Override
    public void ensureMetadataTable(Connection connection) {}

    @Override
    public void writeWatermark(Connection connection, String runId, WatermarkToken token) {
      tokens.add(token);
    }
  }

  private static final class RecordingHeartbeatWriter implements HeartbeatMetadataWriter {
    private boolean result = true;

    @Override
    public void ensureHeartbeatTable(Connection connection) {}

    @Override
    public boolean writeHeartbeatIfDue(
        Connection connection,
        String runId,
        String sourceStreamId,
        Instant heartbeatTime,
        Duration minimumInterval) {
      return result;
    }
  }
}
