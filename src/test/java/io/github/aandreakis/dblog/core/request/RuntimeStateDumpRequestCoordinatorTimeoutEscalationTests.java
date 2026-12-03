package io.github.aandreakis.dblog.core.request;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.runtime.telemetry.RuntimeMeasurementWrappers;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.tap.Tap;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RuntimeStateDumpRequestCoordinatorTimeoutEscalationTests {
  private static final long SECOND = Duration.ofSeconds(1).toNanos();

  @TempDir Path tempDir;

  @Test
  void transientWindowTimeoutsDeferWithExponentialBackoffAndResetOnSuccess() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request = new DumpRequest("req-backoff", DumpScope.TABLE, schema.tableId(), List.of());
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(
            Duration.ofSeconds(30),
            List.of(
                timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false),
                timeout(WindowWaitTimeoutException.TimeoutKind.MAX_WINDOW_DURATION_EXCEEDED, true),
                tableBatch(request, schema),
                timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false),
                tableBatch(request, schema)));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("backoff"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              windows,
              new ScriptedRepairCoordinator(Duration.ofSeconds(30), List.of()),
              () -> List.of(schema),
              100,
              NoopTap.INSTANCE,
              5,
              clock::get);

      // Timeout 1 at t=0 -> rethrows, defers 1s.
      assertThatThrownBy(() -> coordinator.coordinateNextBatch((r, t, tx, ev) -> {}))
          .isInstanceOf(WindowWaitTimeoutException.class);
      assertThat(windows.calls).isEqualTo(1);
      assertThat(state(stateStore, "req-backoff")).isEqualTo(DumpRequestState.ACTIVE);

      clock.set(SECOND - 1);
      assertThat(coordinator.coordinateNextBatch((r, t, tx, ev) -> {})).isEmpty();
      assertThat(windows.calls).isEqualTo(1);

      // Timeout 2 at t=1s -> rethrows, defers 2s (until t=3s).
      clock.set(SECOND);
      assertThatThrownBy(() -> coordinator.coordinateNextBatch((r, t, tx, ev) -> {}))
          .isInstanceOf(WindowWaitTimeoutException.class);
      assertThat(windows.calls).isEqualTo(2);

      clock.set(3 * SECOND - 1);
      assertThat(coordinator.coordinateNextBatch((r, t, tx, ev) -> {})).isEmpty();
      assertThat(windows.calls).isEqualTo(2);

      // Attempt 3 at t=3s succeeds -> resets streak and backoff back to 1s.
      clock.set(3 * SECOND);
      assertThat(coordinator.coordinateNextBatch((r, t, tx, ev) -> {})).isPresent();
      assertThat(windows.calls).isEqualTo(3);

      // Next timeout at t=3s defers 1s (NOT 4s!).
      assertThatThrownBy(() -> coordinator.coordinateNextBatch((r, t, tx, ev) -> {}))
          .isInstanceOf(WindowWaitTimeoutException.class);
      assertThat(windows.calls).isEqualTo(4);

      clock.set(4 * SECOND - 1);
      assertThat(coordinator.coordinateNextBatch((r, t, tx, ev) -> {})).isEmpty();
      assertThat(windows.calls).isEqualTo(4);

      clock.set(4 * SECOND);
      assertThat(coordinator.coordinateNextBatch((r, t, tx, ev) -> {})).isPresent();
      assertThat(windows.calls).isEqualTo(5);
    }
  }

  @Test
  void terminalEscalationFailsTableRequestClearsActiveChunkAndContinuesToNextRequest()
      throws Exception {
    TableSchema widgets = schema("widgets");
    TableSchema orders = schema("orders");
    DumpRequest stuck = new DumpRequest("req-stuck", DumpScope.TABLE, widgets.tableId(), List.of());
    DumpRequest healthy = new DumpRequest("req-healthy", DumpScope.TABLE, orders.tableId(), List.of());
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(
            Duration.ofSeconds(30),
            List.of(
                timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false),
                timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false),
                timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false),
                tableBatch(healthy, orders)));
    RecordingTap tap = new RecordingTap();
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("escalate-table"))) {
      stateStore.dumpRequests().upsert(stuck);
      stateStore.dumpRequests().upsert(healthy);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              windows,
              new ScriptedRepairCoordinator(Duration.ofSeconds(30), List.of()),
              () -> List.of(widgets, orders),
              100,
              tap,
              3,
              clock::get);

      // Attempts 1 and 2 rethrow and defer (1s, then 2s).
      assertThatThrownBy(() -> coordinator.coordinateNextBatch((r, t, tx, ev) -> {}))
          .isInstanceOf(WindowWaitTimeoutException.class);
      clock.set(SECOND);
      assertThatThrownBy(() -> coordinator.coordinateNextBatch((r, t, tx, ev) -> {}))
          .isInstanceOf(WindowWaitTimeoutException.class);
      clock.set(3 * SECOND);

      // Attempt 3 hits maxConsecutiveWindowTimeouts=3 -> clears active chunk, fails req-stuck,
      // and immediately coordinates req-healthy!
      ScheduledRequestBatch<TestTransaction> next =
          coordinator.coordinateNextBatch((r, t, tx, ev) -> {}).orElseThrow();
      assertThat(next.request().requestId()).isEqualTo("req-healthy");

      DumpRequestStatus stuckStatus = stateStore.dumpRequests().loadStatus("req-stuck").orElseThrow();
      assertThat(stuckStatus.state()).isEqualTo(DumpRequestState.FAILED);
      assertThat(stuckStatus.failureReason()).contains("dblog_meta.watermarks");
      assertThat(windows.abortedChunks).containsExactly("req-stuck:" + widgets.tableId().displayName());
      assertThat(stateStore.schemas().loadFullDumpRequiredSignals()).isEmpty();
      assertThat(tap.errors).singleElement().asString().contains("WindowWaitTimeoutException");
      assertThat(tap.transitions)
          .contains("req-stuck:null->ACTIVE", "req-stuck:ACTIVE->FAILED");
    }
  }

  @Test
  void terminalEscalationForPrimaryKeysWithLowSeenAdvisesMaxWindowDuration() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "req-repair-stuck", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("1"));
    ScriptedRepairCoordinator repairs =
        new ScriptedRepairCoordinator(
            Duration.ofSeconds(30),
            List.of(
                timeout(WindowWaitTimeoutException.TimeoutKind.MAX_WINDOW_DURATION_EXCEEDED, true),
                timeout(WindowWaitTimeoutException.TimeoutKind.MAX_WINDOW_DURATION_EXCEEDED, true)));
    RecordingTap tap = new RecordingTap();
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("escalate-pk"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              new ScriptedDumpWindowCoordinator(Duration.ofSeconds(30), List.of()),
              repairs,
              () -> List.of(schema),
              100,
              tap,
              2,
              clock::get);

      assertThatThrownBy(() -> coordinator.coordinateNextBatch((r, t, tx, ev) -> {}))
          .isInstanceOf(WindowWaitTimeoutException.class);
      clock.set(SECOND);
      assertThat(coordinator.coordinateNextBatch((r, t, tx, ev) -> {})).isEmpty();

      DumpRequestStatus status = stateStore.dumpRequests().loadStatus("req-repair-stuck").orElseThrow();
      assertThat(status.state()).isEqualTo(DumpRequestState.FAILED);
      assertThat(status.failureReason())
          .contains("dblog.runtime.max-window-duration")
          .contains("LOW");
      assertThat(stateStore.schemas().loadFullDumpRequiredSignals()).isEmpty();
      assertThat(tap.transitions).contains("req-repair-stuck:ACTIVE->FAILED");
    }
  }

  @Test
  void terminalEscalationForAllTablesClearsActiveChunkOnTheFailingTableAndDoesNotMarkCompleted()
      throws Exception {
    TableSchema table1 = schema("t1");
    TableSchema table2 = schema("t2");
    DumpRequest request = new DumpRequest("req-all-stuck", DumpScope.ALL_TABLES, null, List.of());
    // Table 1 has no remaining work (Optional.empty()), Table 2 times out twice.
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(
            Duration.ofSeconds(30),
            List.of(
                Optional.empty(),
                timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false),
                Optional.empty(),
                timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false)));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("escalate-all"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              windows,
              new ScriptedRepairCoordinator(Duration.ofSeconds(30), List.of()),
              () -> List.of(table1, table2),
              100,
              NoopTap.INSTANCE,
              2,
              clock::get);

      assertThatThrownBy(() -> coordinator.coordinateNextBatch((r, t, tx, ev) -> {}))
          .isInstanceOf(WindowWaitTimeoutException.class);
      clock.set(SECOND);
      assertThat(coordinator.coordinateNextBatch((r, t, tx, ev) -> {})).isEmpty();

      DumpRequestStatus status = stateStore.dumpRequests().loadStatus("req-all-stuck").orElseThrow();
      assertThat(status.state()).isEqualTo(DumpRequestState.FAILED);
      assertThat(windows.abortedChunks)
          .containsExactly("req-all-stuck:" + table2.tableId().displayName());
    }
  }

  @Test
  void terminalTimeoutEscalationRethrowsWhenBufferingCallerHasConsumedLogEvents()
      throws Exception {
    TableSchema widgets = schema("widgets");
    DumpRequest stuck = new DumpRequest("req-buf-stuck", DumpScope.TABLE, widgets.tableId(), List.of());
    ChangeEvent consumedLogEvent =
        new ChangeEvent(
            widgets.tableId(),
            io.github.aandreakis.dblog.core.model.OperationType.INSERT,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            ImmutableRowImage.of(Map.of("id", 99L)),
            null,
            ImmutableRowImage.of(Map.of("id", 99L, "name", "live-row")),
            new ComparablePosition(99),
            "tx-99",
            null);
    WindowWaitTimeoutException terminalTimeoutWithConsumedEvents =
        new WindowWaitTimeoutException(
            "window timed out with buffered events",
            WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT,
            Duration.ofSeconds(30),
            Duration.ofSeconds(30),
            1L,
            true,
            List.of(consumedLogEvent),
            Instant.parse("2026-04-10T00:00:01Z"));
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(
            Duration.ofSeconds(30), List.of(terminalTimeoutWithConsumedEvents));
    RecordingTap tap = new RecordingTap();
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("escalate-buf"))) {
      stateStore.dumpRequests().upsert(stuck);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              windows,
              new ScriptedRepairCoordinator(Duration.ofSeconds(30), List.of()),
              () -> List.of(widgets),
              100,
              tap,
              1,
              clock::get);

      assertThatThrownBy(coordinator::coordinateNextBatch)
          .isSameAs(terminalTimeoutWithConsumedEvents)
          .satisfies(
              ex ->
                  assertThat(((WindowWaitTimeoutException) ex).consumedLogEvents())
                      .containsExactly(consumedLogEvent));

      DumpRequestStatus status = stateStore.dumpRequests().loadStatus("req-buf-stuck").orElseThrow();
      assertThat(status.state()).isEqualTo(DumpRequestState.FAILED);
      assertThat(windows.abortedChunks)
          .containsExactly("req-buf-stuck:" + widgets.tableId().displayName());
    }
  }

  @Test
  void zeroMaxConsecutiveWindowTimeoutsDisablesTerminalEscalationAndCapsBackoffAt30Seconds()
      throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request = new DumpRequest("req-unlimited", DumpScope.TABLE, schema.tableId(), List.of());
    List<Object> timeouts = new ArrayList<>();
    for (int i = 0; i < 7; i++) {
      timeouts.add(timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false));
    }
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(Duration.ofSeconds(30), timeouts);
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("unlimited"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              windows,
              new ScriptedRepairCoordinator(Duration.ofSeconds(30), List.of()),
              () -> List.of(schema),
              100,
              NoopTap.INSTANCE,
              0,
              clock::get);

      long now = 0L;
      for (long expectedDelaySec : new long[] {1, 2, 4, 8, 16, 30, 30}) {
        assertThatThrownBy(() -> coordinator.coordinateNextBatch((r, t, tx, ev) -> {}))
            .isInstanceOf(WindowWaitTimeoutException.class);
        int callsAfterTimeout = windows.calls;
        clock.set(now + expectedDelaySec * SECOND - 1);
        assertThat(coordinator.coordinateNextBatch((r, t, tx, ev) -> {})).isEmpty();
        assertThat(windows.calls).isEqualTo(callsAfterTimeout);
        now += expectedDelaySec * SECOND;
        clock.set(now);
      }
      assertThat(windows.calls).isEqualTo(7);
      assertThat(state(stateStore, "req-unlimited")).isEqualTo(DumpRequestState.ACTIVE);
    }
  }

  @Test
  void instrumentedCoordinatorForwardsStreamingLogConsumerAndRecordsMetrics() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request = new DumpRequest("req-inst", DumpScope.TABLE, schema.tableId(), List.of());
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(Duration.ofSeconds(30), List.of(tableBatch(request, schema)));
    SimpleMeterRegistry registry = new SimpleMeterRegistry();

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("inst"))) {
      stateStore.dumpRequests().upsert(request);
      DumpRequestCoordinator<TestTransaction> delegate =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              windows,
              new ScriptedRepairCoordinator(Duration.ofSeconds(30), List.of()),
              () -> List.of(schema),
              100,
              NoopTap.INSTANCE);
      DumpRequestCoordinator<TestTransaction> instrumented =
          RuntimeMeasurementWrappers.instrumentCoordinator("postgres", registry, delegate);

      List<String> forwarded = new ArrayList<>();
      WindowLogConsumer<TestTransaction> consumer =
          (r, t, tx, ev) -> forwarded.add(r + ":" + t.tableName() + ":" + tx.transactionId());
      Optional<ScheduledRequestBatch<TestTransaction>> batch =
          instrumented.coordinateNextBatch(consumer);

      assertThat(batch).isPresent();
      assertThat(windows.lastConsumer).isNotNull();
      assertThat(windows.lastConsumer).isNotInstanceOf(WindowLogConsumer.Buffering.class);
      windows.lastConsumer.onInWindowLogTransaction(
          "req-inst",
          schema.tableId(),
          new TestTransaction("tx-fwd", new ComparablePosition(1), List.of()),
          List.of());
      assertThat(forwarded).containsExactly("req-inst:widgets:tx-fwd");
      assertThat(
              registry
                  .counter(
                      "dblog.runtime.request_coordinator.coordinate.calls.total",
                      "adapter",
                      "postgres")
                  .count())
          .isEqualTo(1.0d);
      assertThat(
              registry
                  .counter(
                      "dblog.runtime.request_coordinator.batches.table.total",
                      "adapter",
                      "postgres")
                  .count())
          .isEqualTo(1.0d);
    }
  }

  private static WindowWaitTimeoutException timeout(
      WindowWaitTimeoutException.TimeoutKind kind, boolean lowReceived) {
    return new WindowWaitTimeoutException(
        "timed out (" + kind + ", lowWatermarkReceived=" + lowReceived + ")",
        kind,
        Duration.ofSeconds(30),
        Duration.ofSeconds(30),
        lowReceived ? 3L : 0L,
        lowReceived,
        List.of(),
        null);
  }

  private static DumpRequestState state(H2RuntimeStateStore stateStore, String requestId) {
    return stateStore.dumpRequests().loadStatus(requestId).orElseThrow().state();
  }

  private static DumpWindowBatch<TestTransaction> tableBatch(DumpRequest request, TableSchema schema) {
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1", "name", "a")),
            "1",
            true);
    WatermarkWindow window = new WatermarkWindow(new WatermarkToken("lw"), new WatermarkToken("hw"));
    return new DumpWindowBatch<>(
        DumpTableProgress.initial(request.requestId(), schema.tableId().displayName(), schema.fingerprint())
            .captureRequestUpperBound(schema, "1")
            .beginChunk(chunk, window),
        chunk,
        window,
        List.of(),
        new TestTransaction("tx-hw", new ComparablePosition(1), List.of()));
  }

  private static TableSchema schema(String table) {
    return TableSchema.create(
        new TableId("source", "appdb", table),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-04-10T00:00:00Z"));
  }

  private record TestTransaction(
      String transactionId, ComparablePosition checkpointPosition, List<ChangeEvent> events)
      implements io.github.aandreakis.dblog.adapter.api.SourceTransaction<ComparablePosition> {
    @Override
    public Instant commitTimestamp() {
      return Instant.parse("2026-03-25T00:00:00Z");
    }
  }

  private record ComparablePosition(int ordinal)
      implements SourcePosition, Comparable<ComparablePosition> {
    @Override
    public String displayValue() {
      return "checkpoint:" + ordinal;
    }

    @Override
    public int compareTo(ComparablePosition other) {
      return Integer.compare(ordinal, other.ordinal);
    }
  }

  private static final class ScriptedDumpWindowCoordinator
      implements DumpWindowCoordinator<TestTransaction> {
    private final Duration waitTimeout;
    private final Deque<Object> script;
    int calls;
    WindowLogConsumer<TestTransaction> lastConsumer;
    final List<String> abortedChunks = new ArrayList<>();

    private ScriptedDumpWindowCoordinator(Duration waitTimeout, List<Object> script) {
      this.waitTimeout = waitTimeout;
      this.script = new ArrayDeque<>(script);
    }

    @Override
    public Duration transactionWaitTimeout() {
      return waitTimeout;
    }

    @Override
    public Optional<DumpWindowOutcome<TestTransaction>> coordinateNextTableChunk(
        String jobId, TableSchema schema, int chunkSize) {
      return coordinateNextTableChunk(jobId, schema, chunkSize, (r, t, tx, ev) -> {});
    }

    @Override
    public Optional<DumpWindowOutcome<TestTransaction>> coordinateNextTableChunk(
        String jobId,
        TableSchema schema,
        int chunkSize,
        WindowLogConsumer<TestTransaction> logConsumer) {
      calls++;
      lastConsumer = logConsumer;
      Object step = script.pollFirst();
      if (step instanceof RuntimeException failure) {
        throw failure;
      }
      if (step instanceof Optional<?> opt) {
        @SuppressWarnings("unchecked")
        Optional<DumpWindowOutcome<TestTransaction>> cast =
            (Optional<DumpWindowOutcome<TestTransaction>>) opt;
        return cast;
      }
      @SuppressWarnings("unchecked")
      DumpWindowOutcome<TestTransaction> outcome = (DumpWindowOutcome<TestTransaction>) step;
      return Optional.ofNullable(outcome);
    }

    @Override
    public boolean hasRemainingTableWork(String jobId, TableSchema schema, int chunkSize) {
      return true;
    }

    @Override
    public void acknowledgeCompletedBatch(DumpWindowOutcome<TestTransaction> outcome) {}

    @Override
    public void abortActiveChunk(String jobId, TableSchema schema) {
      abortedChunks.add(jobId + ":" + schema.tableId().displayName());
    }
  }

  private static final class ScriptedRepairCoordinator
      implements TargetedRepairCoordinator<TestTransaction> {
    private final Duration waitTimeout;
    private final Deque<Object> script;

    private ScriptedRepairCoordinator(Duration waitTimeout, List<Object> script) {
      this.waitTimeout = waitTimeout;
      this.script = new ArrayDeque<>(script);
    }

    @Override
    public Duration transactionWaitTimeout() {
      return waitTimeout;
    }

    @Override
    public TargetedRepairResult<TestTransaction> coordinate(DumpRequest request, TableSchema schema) {
      return coordinate(request, schema, (r, t, tx, ev) -> {});
    }

    @Override
    public TargetedRepairResult<TestTransaction> coordinate(
        DumpRequest request, TableSchema schema, WindowLogConsumer<TestTransaction> logConsumer) {
      Object step = script.pollFirst();
      if (step instanceof RuntimeException failure) {
        throw failure;
      }
      @SuppressWarnings("unchecked")
      TargetedRepairResult<TestTransaction> result = (TargetedRepairResult<TestTransaction>) step;
      return result;
    }

    @Override
    public void acknowledge(TargetedRepairOutcome<TestTransaction> outcome) {}
  }

  private static final class RecordingTap implements Tap {
    final List<String> transitions = new ArrayList<>();
    final List<String> errors = new ArrayList<>();

    @Override public void onSinkBatchStart() {}
    @Override public void onSinkBatchCommit() {}
    @Override public void onSinkEvent(ChangeEvent event, String sinkName) {}
    @Override public void onCdcBatch(List<ChangeEvent> events) {}
    @Override public void onWatermarkWritten(WatermarkLevel level, WatermarkToken token) {}
    @Override public void onWatermarkReceived(WatermarkLevel level, WatermarkToken token, SourcePosition lsn) {}
    @Override public void onChunkSelected(String requestId, Chunk chunk) {}
    @Override public void onChunkCollision(TableSchema schema, ImmutableRowImage removedRow, ChangeEvent cause) {}
    @Override public void onChunkCompleted(String requestId, Chunk chunk, List<ChangeEvent> emittedEvents, SourcePosition hwLsn) {}
    @Override public void onCheckpointAdvanced(SourcePosition position, int bufferedEvents, String reason) {}
    @Override public void onRequestTransition(String requestId, DumpScope scope, TableId table, DumpRequestState previous, DumpRequestState current, String reason) {
      transitions.add(requestId + ":" + previous + "->" + current);
    }
    @Override
    public void onError(String exceptionClass, String message, Map<String, Object> context) {
      errors.add(exceptionClass + ":" + message);
    }
  }

  @Test
  void midWindowLogConsumerFailuresBypassAllRequestCatchBlocksAndPreserveSuppressedRollback()
      throws Exception {
    TableSchema widgets = schema("widgets");
    IllegalArgumentException consumerBoom =
        new IllegalArgumentException("sink or tap contract violation");
    IllegalStateException rollbackFailure = new IllegalStateException("h2 rollback error");

    // 1. PRIMARY_KEYS: mid-window consumer IllegalArgumentException must NOT be caught by
    //    invalid-primary-key-literal handling, and must preserve suppressed rollback exceptions.
    DumpRequest pkReq =
        DumpRequest.fromPrimaryKeyLiterals(
            "req-pk-consumer-boom", DumpScope.PRIMARY_KEYS, widgets.tableId(), widgets, List.of("1"));
    TargetedRepairCoordinator<TestTransaction> throwingRepair =
        new TargetedRepairCoordinator<>() {
          @Override
          public Duration transactionWaitTimeout() {
            return Duration.ofSeconds(30);
          }

          @Override
          public TargetedRepairResult<TestTransaction> coordinate(
              DumpRequest request, TableSchema schema) {
            return coordinate(request, schema, new WindowLogConsumer.Buffering<>());
          }

          @Override
          public TargetedRepairResult<TestTransaction> coordinate(
              DumpRequest request,
              TableSchema schema,
              WindowLogConsumer<TestTransaction> logConsumer) {
            try {
              logConsumer.onInWindowLogTransaction(
                  request.requestId(),
                  schema.tableId(),
                  new TestTransaction("tx-1", new ComparablePosition(1), List.of()),
                  List.of());
            } catch (RuntimeException ex) {
              ex.addSuppressed(rollbackFailure);
              throw ex;
            }
            throw new AssertionError("expected consumer failure");
          }

          @Override
          public void acknowledge(TargetedRepairOutcome<TestTransaction> outcome) {}
        };

    // 2. ALL_TABLES: mid-window consumer WindowWaitTimeoutException / IllegalArgumentException must
    //    bypass request catch blocks and preserve Buffering consumer unwrapped on 0-arg calls.
    DumpRequest allReq = new DumpRequest("req-all-consumer-boom", DumpScope.ALL_TABLES, null, List.of());
    List<Boolean> sawRawBuffering = new ArrayList<>();
    DumpWindowCoordinator<TestTransaction> throwingWindow =
        new DumpWindowCoordinator<>() {
          @Override
          public Duration transactionWaitTimeout() {
            return Duration.ofSeconds(30);
          }

          @Override
          public Optional<DumpWindowOutcome<TestTransaction>> coordinateNextTableChunk(
              String jobId, TableSchema schema, int chunkSize) {
            return coordinateNextTableChunk(
                jobId, schema, chunkSize, new WindowLogConsumer.Buffering<>());
          }

          @Override
          public Optional<DumpWindowOutcome<TestTransaction>> coordinateNextTableChunk(
              String jobId,
              TableSchema schema,
              int chunkSize,
              WindowLogConsumer<TestTransaction> logConsumer) {
            sawRawBuffering.add(logConsumer instanceof WindowLogConsumer.Buffering<?>);
            if (logConsumer instanceof WindowLogConsumer.Buffering<?>) {
              return Optional.of(tableBatch(allReq, schema));
            }
            try {
              logConsumer.onInWindowLogTransaction(
                  jobId,
                  schema.tableId(),
                  new TestTransaction("tx-2", new ComparablePosition(2), List.of()),
                  List.of());
            } catch (RuntimeException ex) {
              ex.addSuppressed(rollbackFailure);
              throw ex;
            }
            throw new AssertionError("expected consumer failure");
          }

          @Override
          public boolean hasRemainingTableWork(String jobId, TableSchema schema, int chunkSize) {
            return true;
          }

          @Override
          public void acknowledgeCompletedBatch(DumpWindowOutcome<TestTransaction> outcome) {}
        };

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("consumer-sentinel"))) {
      stateStore.dumpRequests().upsert(pkReq);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              throwingWindow,
              throwingRepair,
              () -> List.of(widgets),
              100,
              NoopTap.INSTANCE,
              5,
              () -> 0L);

      assertThatThrownBy(
              () ->
                  coordinator.coordinateNextBatch(
                      (reqId, tableId, tx, events) -> {
                        throw consumerBoom;
                      }))
          .isSameAs(consumerBoom)
          .satisfies(ex -> assertThat(ex.getSuppressed()).containsExactly(rollbackFailure));
      assertThat(state(stateStore, "req-pk-consumer-boom")).isEqualTo(DumpRequestState.ACTIVE);
    }

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("consumer-sentinel-all"))) {
      stateStore.dumpRequests().upsert(allReq);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "sourceA",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              throwingWindow,
              throwingRepair,
              () -> List.of(widgets),
              100,
              NoopTap.INSTANCE,
              5,
              () -> 0L);

      // 0-arg overload must preserve WindowLogConsumer.Buffering unwrapped.
      assertThat(coordinator.coordinateNextBatch()).isPresent();
      assertThat(sawRawBuffering).containsExactly(true);

      // Streaming consumer throwing WindowWaitTimeoutException must bypass timeout handler too.
      WindowWaitTimeoutException consumerTimeout =
          timeout(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT, false);
      assertThatThrownBy(
              () ->
                  coordinator.coordinateNextBatch(
                      (reqId, tableId, tx, events) -> {
                        throw consumerTimeout;
                      }))
          .isSameAs(consumerTimeout)
          .satisfies(ex -> assertThat(ex.getSuppressed()).containsExactly(rollbackFailure));
      assertThat(state(stateStore, "req-all-consumer-boom")).isEqualTo(DumpRequestState.ACTIVE);
    }
  }
}
