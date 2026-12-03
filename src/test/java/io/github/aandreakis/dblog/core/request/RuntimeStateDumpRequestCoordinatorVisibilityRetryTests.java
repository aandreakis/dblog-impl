package io.github.aandreakis.dblog.core.request;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.SourceVisibilityPendingException;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A source refusing a dump or repair read because processed transactions are not yet visible
 * ({@link SourceVisibilityPendingException}) defers window-opening calls with a backoff of 1 s
 * doubling to 30 s; it changes no request state, other transitions still run, and the backoff
 * resets after a completed window.
 */
class RuntimeStateDumpRequestCoordinatorVisibilityRetryTests {
  private static final long SECOND = Duration.ofSeconds(1).toNanos();

  @TempDir Path tempDir;

  @Test
  void tableRequestDefersWindowCallsUntilTheRetryTimeAndDoublesTheDelay() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request = new DumpRequest("table-1", DumpScope.TABLE, schema.tableId(), List.of());
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(
            List.of(pending(), pending(), tableBatch(request, schema)));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("table"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, windows, new ScriptedRepairCoordinator(List.of()), List.of(schema), clock);

      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).isEqualTo(1);
      assertThat(state(stateStore, "table-1")).isEqualTo(DumpRequestState.ACTIVE);

      clock.set(SECOND - 1);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).as("no window call before the retry time").isEqualTo(1);

      clock.set(SECOND);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).isEqualTo(2);

      // Second refusal: the delay doubled to 2 s.
      clock.set(3 * SECOND - 1);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).isEqualTo(2);

      clock.set(3 * SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent();
      assertThat(windows.calls).isEqualTo(3);
      assertThat(state(stateStore, "table-1")).isEqualTo(DumpRequestState.ACTIVE);
    }
  }

  @Test
  void delayResetsToOneSecondAfterACompletedWindow() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request = new DumpRequest("table-reset", DumpScope.TABLE, schema.tableId(), List.of());
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(
            List.of(
                pending(),
                pending(),
                tableBatch(request, schema),
                pending(),
                tableBatch(request, schema)));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("reset"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, windows, new ScriptedRepairCoordinator(List.of()), List.of(schema), clock);

      coordinator.coordinateNextBatch(); // refusal at 0 s, retry at 1 s
      clock.set(SECOND);
      coordinator.coordinateNextBatch(); // refusal at 1 s, retry at 3 s
      clock.set(3 * SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent(); // completed window: reset
      assertThat(coordinator.coordinateNextBatch()).isEmpty(); // refusal at 3 s, retry at 4 s
      assertThat(windows.calls).isEqualTo(4);

      clock.set(4 * SECOND - 1);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).isEqualTo(4);
      clock.set(4 * SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent();
      assertThat(windows.calls).isEqualTo(5);
    }
  }

  @Test
  void delayDoublesUpToThirtySeconds() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request = new DumpRequest("table-cap", DumpScope.TABLE, schema.tableId(), List.of());
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(
            List.of(pending(), pending(), pending(), pending(), pending(), pending(), pending()));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("cap"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, windows, new ScriptedRepairCoordinator(List.of()), List.of(schema), clock);

      long now = 0;
      for (long expectedDelaySeconds : new long[] {1, 2, 4, 8, 16, 30, 30}) {
        coordinator.coordinateNextBatch();
        int callsAfterRefusal = windows.calls;
        clock.set(now + expectedDelaySeconds * SECOND - 1);
        coordinator.coordinateNextBatch();
        assertThat(windows.calls).isEqualTo(callsAfterRefusal);
        now += expectedDelaySeconds * SECOND;
        clock.set(now);
      }
      assertThat(windows.calls).isEqualTo(7);
    }
  }

  @Test
  void primaryKeysDelayResetsToOneSecondAfterACompletedRepairWindow() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-reset", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("1"));
    ScriptedRepairCoordinator repairs =
        new ScriptedRepairCoordinator(
            List.of(pending(), repairResult(request, schema), pending(), repairResult(request, schema)));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("repair-reset"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, new ScriptedDumpWindowCoordinator(List.of()), repairs, List.of(schema), clock);

      assertThat(coordinator.coordinateNextBatch()).isEmpty(); // refusal at 0 s, retry at 1 s
      clock.set(SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent(); // completed window: reset
      assertThat(coordinator.coordinateNextBatch()).isEmpty(); // refusal at 1 s, retry at 2 s
      assertThat(repairs.calls).isEqualTo(3);

      clock.set(2 * SECOND - 1);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(repairs.calls).as("1 s after the reset, not 2 s").isEqualTo(3);
      clock.set(2 * SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent();
      assertThat(repairs.calls).isEqualTo(4);
    }
  }

  @Test
  void allTablesDelayResetsToOneSecondAfterACompletedWindow() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request = new DumpRequest("all-reset", DumpScope.ALL_TABLES, null, List.of());
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(
            List.of(pending(), tableBatch(request, schema), pending(), tableBatch(request, schema)));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("all-reset"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, windows, new ScriptedRepairCoordinator(List.of()), List.of(schema), clock);

      assertThat(coordinator.coordinateNextBatch()).isEmpty(); // refusal at 0 s, retry at 1 s
      clock.set(SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent(); // completed window: reset
      assertThat(coordinator.coordinateNextBatch()).isEmpty(); // refusal at 1 s, retry at 2 s
      assertThat(windows.calls).isEqualTo(3);

      clock.set(2 * SECOND - 1);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).as("1 s after the reset, not 2 s").isEqualTo(3);
      clock.set(2 * SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent();
      assertThat(windows.calls).isEqualTo(4);
    }
  }

  @Test
  void otherRequestTransitionsStillRunWhileWindowCallsAreDeferred() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest deferred = new DumpRequest("deferred", DumpScope.TABLE, schema.tableId(), List.of());
    DumpRequest missingTable =
        new DumpRequest(
            "missing-table", DumpScope.TABLE, new TableId("source", "appdb", "gone"), List.of());
    ScriptedDumpWindowCoordinator windows = new ScriptedDumpWindowCoordinator(List.of(pending()));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("others"))) {
      stateStore.dumpRequests().upsert(deferred);
      stateStore.dumpRequests().upsert(missingTable);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, windows, new ScriptedRepairCoordinator(List.of()), List.of(schema), clock);

      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(coordinator.coordinateNextBatch()).isEmpty();

      assertThat(windows.calls).isEqualTo(1);
      assertThat(state(stateStore, "deferred")).isEqualTo(DumpRequestState.ACTIVE);
      assertThat(state(stateStore, "missing-table")).isEqualTo(DumpRequestState.FAILED);
    }
  }

  @Test
  void primaryKeysRequestIsDeferredNotFailedAsInvalidInput() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-1", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("1"));
    ScriptedRepairCoordinator repairs =
        new ScriptedRepairCoordinator(List.of(pending(), repairResult(request, schema)));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("repair"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, new ScriptedDumpWindowCoordinator(List.of()), repairs, List.of(schema), clock);

      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(state(stateStore, "repair-1")).isEqualTo(DumpRequestState.ACTIVE);

      clock.set(SECOND - 1);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(repairs.calls).isEqualTo(1);

      clock.set(SECOND);
      ScheduledRequestBatch<TestTransaction> batch = coordinator.coordinateNextBatch().orElseThrow();
      assertThat(batch.request().requestId()).isEqualTo("repair-1");
      assertThat(repairs.calls).isEqualTo(2);
    }
  }

  @Test
  void allTablesRequestIsDeferredWithoutBeingMarkedCompleted() throws Exception {
    TableSchema schema = schema("widgets");
    DumpRequest request = new DumpRequest("all-1", DumpScope.ALL_TABLES, null, List.of());
    ScriptedDumpWindowCoordinator windows =
        new ScriptedDumpWindowCoordinator(List.of(pending(), tableBatch(request, schema)));
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("all"))) {
      stateStore.dumpRequests().upsert(request);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, windows, new ScriptedRepairCoordinator(List.of()), List.of(schema), clock);

      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(state(stateStore, "all-1")).isEqualTo(DumpRequestState.ACTIVE);

      clock.set(SECOND / 2);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).isEqualTo(1);
      assertThat(state(stateStore, "all-1"))
          .as("a deferred ALL_TABLES request is not done")
          .isEqualTo(DumpRequestState.ACTIVE);

      clock.set(SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent();
      assertThat(windows.calls).isEqualTo(2);
    }
  }

  @Test
  void queuedValidRequestsAreNotPromotedToActiveWhileWindowCallsAreDeferred() throws Exception {
    TableSchema widgets = schema("widgets");
    TableSchema items = schema("items");
    DumpRequest activeDeferred =
        new DumpRequest("req-1-table", DumpScope.TABLE, widgets.tableId(), List.of());
    DumpRequest queuedTable =
        new DumpRequest("req-2-table", DumpScope.TABLE, items.tableId(), List.of());
    DumpRequest queuedPrimaryKeys =
        DumpRequest.fromPrimaryKeyLiterals(
            "req-3-pk", DumpScope.PRIMARY_KEYS, items.tableId(), items, List.of("1"));
    DumpRequest queuedAllTables =
        new DumpRequest("req-4-all", DumpScope.ALL_TABLES, null, List.of());
    ScriptedDumpWindowCoordinator windows = new ScriptedDumpWindowCoordinator(List.of(pending()));
    ScriptedRepairCoordinator repairs = new ScriptedRepairCoordinator(List.of());
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("no-eager-active"))) {
      stateStore.dumpRequests().upsert(activeDeferred);
      stateStore.dumpRequests().upsert(queuedTable);
      stateStore.dumpRequests().upsert(queuedPrimaryKeys);
      stateStore.dumpRequests().upsert(queuedAllTables);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, windows, repairs, List.of(widgets, items), clock);

      // Call 1 activates req-1-table and hits visibility pending (deferral 1s).
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(state(stateStore, "req-1-table")).isEqualTo(DumpRequestState.ACTIVE);

      // Call 2 while deferred: none of the queued valid requests may be promoted to ACTIVE.
      clock.set(SECOND / 2);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).isEqualTo(1);
      assertThat(repairs.calls).isZero();
      assertThat(state(stateStore, "req-1-table")).isEqualTo(DumpRequestState.ACTIVE);
      assertThat(stateStore.dumpRequests().loadStatus("req-2-table"))
          .as("queued TABLE request must stay PENDING while deferred")
          .isEmpty();
      assertThat(stateStore.dumpRequests().loadStatus("req-3-pk"))
          .as("queued PRIMARY_KEYS request must stay PENDING while deferred")
          .isEmpty();
      assertThat(stateStore.dumpRequests().loadStatus("req-4-all"))
          .as("queued ALL_TABLES request must stay PENDING while deferred")
          .isEmpty();
    }
  }

  @Test
  void visibilityRetryDelayResetsToOneSecondWhenRequestCompletesWithEmptyOutcome()
      throws Exception {
    TableSchema widgets = schema("widgets");
    TableSchema items = schema("items");
    DumpRequest emptyTable =
        new DumpRequest("empty-table", DumpScope.TABLE, widgets.tableId(), List.of());
    DumpRequest nextTable =
        new DumpRequest("next-table", DumpScope.TABLE, items.tableId(), List.of());
    // Two visibility refusals double backoff from 1s -> 2s -> 4s, then empty-table completes
    // via Optional.empty(), which must reset visibilityRetryDelayNanos back to 1s.
    List<Object> script =
        List.of(
            pending(), // t=0, delay 1s -> next delay 2s
            pending(), // t=1s, delay 2s -> next delay 4s
            Optional.empty(), // t=3s, empty -> completes empty-table, resets delay to 1s!
            pending(), // t=3s for next-table -> delay must be 1s (retry at 4s), not 4s!
            tableBatch(nextTable, items));
    ScriptedDumpWindowCoordinator windows = new ScriptedDumpWindowCoordinator(script);
    AtomicLong clock = new AtomicLong(0);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("empty-reset"))) {
      stateStore.dumpRequests().upsert(emptyTable);
      stateStore.dumpRequests().upsert(nextTable);
      RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator =
          coordinator(stateStore, windows, new ScriptedRepairCoordinator(List.of()), List.of(widgets, items), clock);

      assertThat(coordinator.coordinateNextBatch()).isEmpty(); // refusal at 0s
      clock.set(SECOND);
      assertThat(coordinator.coordinateNextBatch()).isEmpty(); // refusal at 1s (next retry at 3s)
      clock.set(3 * SECOND);
      // empty-table completes with Optional.empty(), then next-table hits refusal at 3s
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(state(stateStore, "empty-table")).isEqualTo(DumpRequestState.COMPLETED);
      assertThat(windows.calls).isEqualTo(4);

      // If reset worked, retry is at 4s (not 7s).
      clock.set(4 * SECOND - 1);
      assertThat(coordinator.coordinateNextBatch()).isEmpty();
      assertThat(windows.calls).isEqualTo(4);

      clock.set(4 * SECOND);
      assertThat(coordinator.coordinateNextBatch()).isPresent();
      assertThat(windows.calls).isEqualTo(5);
    }
  }

  private static RuntimeStateDumpRequestCoordinator<TestTransaction> coordinator(
      H2RuntimeStateStore stateStore,
      DumpWindowCoordinator<TestTransaction> windows,
      TargetedRepairCoordinator<TestTransaction> repairs,
      List<TableSchema> schemas,
      AtomicLong clock) {
    return new RuntimeStateDumpRequestCoordinator<>(
        "PostgreSQL",
        "sourceA",
        stateStore.dumpRequests(),
        stateStore.schemas(),
        windows,
        repairs,
        () -> schemas,
        100,
        NoopTap.INSTANCE,
        clock::get);
  }

  private static DumpRequestState state(H2RuntimeStateStore stateStore, String requestId) {
    return stateStore.dumpRequests().loadStatus(requestId).orElseThrow().state();
  }

  private static SourceVisibilityPendingException pending() {
    return new SourceVisibilityPendingException(
        "processed transactions are not yet visible", Map.of("123", Duration.ofMillis(5)));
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

  private static TargetedRepairResult<TestTransaction> repairResult(
      DumpRequest request, TableSchema schema) {
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1", "name", "a")),
            "1",
            true);
    TargetedRepairBatch<TestTransaction> batch =
        new TargetedRepairBatch<>(
            request,
            chunk,
            new WatermarkWindow(new WatermarkToken("lw"), new WatermarkToken("hw")),
            List.of(),
            List.of(),
            new TestTransaction("tx-hw", new ComparablePosition(1), List.of()));
    return new TargetedRepairResult<>(Optional.of(batch), List.of());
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

  /** Each call takes the next scripted step: a batch to return or an exception to throw. */
  private static final class ScriptedDumpWindowCoordinator
      implements DumpWindowCoordinator<TestTransaction> {
    private final Deque<Object> script;
    private int calls;

    private ScriptedDumpWindowCoordinator(List<Object> script) {
      this.script = new ArrayDeque<>(script);
    }

    @Override
    public Optional<DumpWindowOutcome<TestTransaction>> coordinateNextTableChunk(
        String jobId, TableSchema schema, int chunkSize) {
      calls++;
      Object step = script.pollFirst();
      if (step instanceof RuntimeException failure) {
        throw failure;
      }
      if (step instanceof Optional<?> opt && opt.isEmpty()) {
        return Optional.empty();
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
  }

  private static final class ScriptedRepairCoordinator
      implements TargetedRepairCoordinator<TestTransaction> {
    private final Deque<Object> script;
    private int calls;

    private ScriptedRepairCoordinator(List<Object> script) {
      this.script = new ArrayDeque<>(script);
    }

    @Override
    public TargetedRepairResult<TestTransaction> coordinate(DumpRequest request, TableSchema schema) {
      calls++;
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
}
