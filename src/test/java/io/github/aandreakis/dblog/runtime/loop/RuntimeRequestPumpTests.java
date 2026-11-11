package io.github.aandreakis.dblog.runtime.loop;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.SourceRuntime;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.core.checkpoint.CheckpointFlushPolicy;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestCoordinator;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.request.ScheduledRequestBatch;
import io.github.aandreakis.dblog.core.request.TargetedRepairBatch;
import io.github.aandreakis.dblog.runtime.observer.RuntimeLoopObserver;
import io.github.aandreakis.dblog.sink.api.ChangeEventSink;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class RuntimeRequestPumpTests {
  @Test
  void processPendingRequestsAppendsBatchAndAcknowledgesCoordinator() throws Exception {
    FakeRuntime runtime = new FakeRuntime(List.of());
    RecordingSink sink = new RecordingSink();
    RecordingObserver observer = new RecordingObserver();
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            observer, NoopTap.INSTANCE);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump,
            observer,
            Duration.ofSeconds(1),
            new AtomicBoolean(false));

    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "request-1",
            DumpScope.PRIMARY_KEYS,
            new TableId("source", "appdb", "widgets"),
            schema(),
            List.of("1"));
    TestTransaction checkpointTransaction = transaction("tx-1", 1, 1);
    ScheduledRequestBatch<TestTransaction> batch =
        ScheduledRequestBatch.targetedRepair(
            request,
            new TargetedRepairBatch<>(
                request,
                io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
                    request.requestId(),
                    request.tableId().displayName(),
                    schema(),
                    null,
                    List.of(Map.of("id", 1)),
                    "1",
                    true),
                new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-1"),
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-1")),
                List.of(),
                checkpointTransaction.events(),
                checkpointTransaction));
    FakeCoordinator coordinator = new FakeCoordinator(List.of(batch));

    requestPump.processPendingRequests(coordinator, Duration.ofMillis(5));

    assertThat(sink.batches).hasSize(1);
    assertThat(sink.batches.getFirst()).hasSize(1);
    assertThat(coordinator.acknowledgedBatches).containsExactly(batch);
    assertThat(observer.pendingRequestCounts).containsExactly(1, 0);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void processPendingRequestsDrainsARequestSubmittedWhileAnotherIsServed() throws Exception {
    FakeRuntime runtime = new FakeRuntime(List.of());
    RecordingSink sink = new RecordingSink();
    RecordingObserver observer = new RecordingObserver();
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            observer, NoopTap.INSTANCE);
    // A refresh interval far longer than the test: the periodic refresh never sees the late
    // request, so only a read of the store before the drain returns can find it.
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump,
            observer,
            Duration.ofMinutes(10),
            new AtomicBoolean(false));
    ScheduledRequestBatch<TestTransaction> first = repairBatch("request-1", 1);
    ScheduledRequestBatch<TestTransaction> late = repairBatch("request-2", 2);
    FakeCoordinator coordinator = new FakeCoordinator(List.of(first));

    requestPump.processPendingRequests(
        coordinator,
        Duration.ofMillis(5),
        batch -> {
          // Another caller submits a request while the first one is being served.
          if (batch == first) {
            coordinator.batches.addLast(late);
          }
        });

    assertThat(coordinator.acknowledgedBatches).containsExactly(first, late);
    assertThat(coordinator.pendingRequestCount()).isZero();
    assertThat(sink.batches).hasSize(2);
    // 1 at the start and 0 at the end. The observer sees no zero while the late request is
    // queued: the count after the first request is read from the store before it is published.
    assertThat(observer.pendingRequestCounts).containsExactly(1, 0);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void processPendingRequestsReadsTheStoreOnceMoreBeforeItReturns() throws Exception {
    FakeRuntime runtime = new FakeRuntime(List.of());
    RecordingObserver observer = new RecordingObserver();
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            new RecordingSink(),
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            observer, NoopTap.INSTANCE);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump,
            observer,
            Duration.ofMinutes(10),
            new AtomicBoolean(false));
    FakeCoordinator coordinator = new FakeCoordinator(List.of(repairBatch("request-1", 1)));

    requestPump.processPendingRequests(coordinator, Duration.ofMillis(5));

    // One read at the start and one after the last request completed. A drain of an empty
    // queue reads the store only once.
    assertThat(coordinator.pendingRequestCountCalls).isEqualTo(2);
    FakeCoordinator empty = new FakeCoordinator(List.of());
    requestPump.processPendingRequests(empty, Duration.ofMillis(5));
    assertThat(empty.pendingRequestCountCalls).isEqualTo(1);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void processPendingRequestsReturnsToSchedulingUnderContinuousTraffic() throws Exception {
    // A coordinator whose window calls are deferred returns no batch; the idle drain that
    // follows must not run forever while transactions keep arriving.
    EndlessRuntime runtime = new EndlessRuntime();
    RecordingObserver observer = new RecordingObserver();
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            events -> {} /* retains nothing under endless traffic */,
            new BufferedCheckpointDispatcher<>(
                runtime,
                new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
                observer,
                NoopTap.INSTANCE),
            observer,
            Duration.ofMillis(1),
            Duration.ofSeconds(5),
            new AtomicBoolean(false),
            NoopTap.INSTANCE);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(streamingPump, observer, Duration.ofMillis(1), new AtomicBoolean(false));
    DeferringCoordinator coordinator = new DeferringCoordinator(3);

    requestPump.processPendingRequests(coordinator, Duration.ofMillis(20));

    assertThat(coordinator.coordinateCalls).isEqualTo(3);
    assertThat(runtime.reads).isGreaterThan(0);
  }

  private static ScheduledRequestBatch<TestTransaction> repairBatch(String requestId, int ordinal) {
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            requestId,
            DumpScope.PRIMARY_KEYS,
            new TableId("source", "appdb", "widgets"),
            schema(),
            List.of(String.valueOf(ordinal)));
    TestTransaction checkpointTransaction = transaction("tx-" + ordinal, ordinal, 1);
    return ScheduledRequestBatch.targetedRepair(
        request,
        new TargetedRepairBatch<>(
            request,
            io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
                request.requestId(),
                request.tableId().displayName(),
                schema(),
                null,
                List.of(Map.of("id", ordinal)),
                String.valueOf(ordinal),
                true),
            new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
                new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-" + ordinal),
                new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-" + ordinal)),
            List.of(),
            checkpointTransaction.events(),
            checkpointTransaction));
  }

  private static io.github.aandreakis.dblog.core.schema.TableSchema schema() {
    return io.github.aandreakis.dblog.core.schema.TableSchema.create(
        new TableId("source", "appdb", "widgets"),
        List.of(
            new io.github.aandreakis.dblog.core.schema.ColumnDefinition(
                "id",
                "bigint",
                io.github.aandreakis.dblog.core.schema.NeutralColumnType.INTEGER,
                true,
                false)),
        Instant.parse("2026-03-25T00:00:00Z"));
  }

  @Test
  void runUntilStoppedFallsBackToStreamingWhenNoPendingBatchExists() throws Exception {
    TestTransaction transaction = transaction("tx-stream", 2, 1);
    FakeRuntime runtime = new FakeRuntime(List.of(transaction));
    RecordingSink sink = new RecordingSink();
    RecordingObserver observer = new RecordingObserver();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new BufferedCheckpointDispatcher<>(
                runtime,
                new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
                observer, NoopTap.INSTANCE),
            observer,
            Duration.ofMillis(1),
            Duration.ofSeconds(5),
            stopRequested, NoopTap.INSTANCE);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(streamingPump, observer, Duration.ofSeconds(1), stopRequested);
    FakeCoordinator coordinator = new FakeCoordinator(List.of());
    coordinator.onCoordinate = () -> requestPump.requestStop();

    requestPump.runUntilStopped(coordinator, "runtime-streaming");

    assertThat(sink.batches).hasSize(1);
    assertThat(runtime.acknowledgedTransactions).containsExactly(transaction);
  }

  @Test
  void idlePollBackoffDoublesUntilTheStreamingCapAndResetsAfterWork() {
    FakeRuntime runtime = new FakeRuntime(List.of());
    RecordingSink sink = new RecordingSink();
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new BufferedCheckpointDispatcher<>(
                runtime,
                new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
                RuntimeLoopObserver.noop(), NoopTap.INSTANCE),
            RuntimeLoopObserver.noop(),
            Duration.ofMillis(64),
            Duration.ofSeconds(5),
            new AtomicBoolean(false), NoopTap.INSTANCE);

    RuntimeRequestPump.IdlePollBackoff backoff =
        new RuntimeRequestPump.IdlePollBackoff(streamingPump);

    assertThat(backoff.currentInterval()).isEqualTo(Duration.ofMillis(1));
    assertThat(backoff.nextSleepIntervalAfterIdle()).isEqualTo(Duration.ofMillis(1));
    assertThat(backoff.nextSleepIntervalAfterIdle()).isEqualTo(Duration.ofMillis(2));
    assertThat(backoff.nextSleepIntervalAfterIdle()).isEqualTo(Duration.ofMillis(4));
    assertThat(backoff.nextSleepIntervalAfterIdle()).isEqualTo(Duration.ofMillis(8));
    assertThat(backoff.nextSleepIntervalAfterIdle()).isEqualTo(Duration.ofMillis(16));
    assertThat(backoff.nextSleepIntervalAfterIdle()).isEqualTo(Duration.ofMillis(32));
    assertThat(backoff.nextSleepIntervalAfterIdle()).isEqualTo(Duration.ofMillis(32));

    backoff.reset();

    assertThat(backoff.currentInterval()).isEqualTo(Duration.ofMillis(1));
  }

  private static TestTransaction transaction(String transactionId, int ordinal, int eventCount) {
    List<ChangeEvent> events = new ArrayList<>();
    for (int index = 0; index < eventCount; index++) {
      events.add(
          ChangeEventTestFixtures.fromRowMaps(
              new TableId("source", "appdb", "widgets"),
              OperationType.INSERT,
              CaptureOrigin.LOG,
              Map.of("id", ordinal),
              null,
              Map.of("id", ordinal),
              new ComparablePosition(ordinal),
              transactionId,
              null));
    }
    return new TestTransaction(transactionId, new ComparablePosition(ordinal), events);
  }

  private record TestTransaction(
      String transactionId, ComparablePosition checkpointPosition, List<ChangeEvent> events)
      implements SourceTransaction<ComparablePosition> {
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

  private static final class FakeRuntime implements SourceRuntime<TestTransaction> {
    private final Deque<TestTransaction> pendingTransactions;
    private final List<TestTransaction> acknowledgedTransactions = new ArrayList<>();

    private FakeRuntime(List<TestTransaction> pendingTransactions) {
      this.pendingTransactions = new ArrayDeque<>(pendingTransactions);
    }

    @Override
    public Optional<TestTransaction> readPendingTransaction() {
      return Optional.ofNullable(pendingTransactions.pollFirst());
    }

    @Override
    public void acknowledge(TestTransaction transaction) {
      acknowledgedTransactions.add(transaction);
    }
  }

  /** A source with continuous traffic: every read returns a new transaction. */
  private static final class EndlessRuntime implements SourceRuntime<TestTransaction> {
    private int reads;

    @Override
    public Optional<TestTransaction> readPendingTransaction() {
      reads++;
      return Optional.of(transaction("tx-" + reads, reads, 1));
    }

    @Override
    public void acknowledge(TestTransaction transaction) {}
  }

  /**
   * Keeps one request pending and returns no batch (as when window calls are deferred) until the
   * given number of calls, then reports no pending request.
   */
  private static final class DeferringCoordinator implements DumpRequestCoordinator<TestTransaction> {
    private final int callsUntilDone;
    private int coordinateCalls;

    private DeferringCoordinator(int callsUntilDone) {
      this.callsUntilDone = callsUntilDone;
    }

    @Override
    public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
      coordinateCalls++;
      return Optional.empty();
    }

    @Override
    public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

    @Override
    public int pendingRequestCount() {
      return coordinateCalls >= callsUntilDone ? 0 : 1;
    }
  }

  private static final class RecordingSink implements ChangeEventSink {
    private final List<List<ChangeEvent>> batches = new ArrayList<>();

    @Override
    public void appendEvents(List<ChangeEvent> events) {
      batches.add(List.copyOf(events));
    }
  }

  private static final class RecordingObserver implements RuntimeLoopObserver<TestTransaction> {
    private final List<Integer> pendingRequestCounts = new ArrayList<>();

    @Override
    public void onPendingRequestCountChanged(int pendingRequestCount) {
      pendingRequestCounts.add(pendingRequestCount);
    }
  }

  private static final class FakeCoordinator implements DumpRequestCoordinator<TestTransaction> {
    private final Deque<ScheduledRequestBatch<TestTransaction>> batches = new ArrayDeque<>();
    private final List<ScheduledRequestBatch<TestTransaction>> acknowledgedBatches = new ArrayList<>();
    private Runnable onCoordinate = () -> {};
    private int pendingRequestCountCalls;

    private FakeCoordinator(List<ScheduledRequestBatch<TestTransaction>> batches) {
      this.batches.addAll(batches);
    }

    @Override
    public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
      onCoordinate.run();
      return Optional.ofNullable(batches.pollFirst());
    }

    @Override
    public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {
      acknowledgedBatches.add(batch);
    }

    @Override
    public int pendingRequestCount() {
      pendingRequestCountCalls++;
      return batches.size();
    }
  }
}
