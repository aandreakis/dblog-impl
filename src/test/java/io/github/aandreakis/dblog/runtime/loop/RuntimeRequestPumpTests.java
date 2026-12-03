package io.github.aandreakis.dblog.runtime.loop;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import org.junit.jupiter.api.io.TempDir;

class RuntimeRequestPumpTests {
  @TempDir java.nio.file.Path tempDir;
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
  void processPendingRequestsAndRunUntilStoppedCallOnRequestBatchOnlyAfterSinkAndAckSucceed()
      throws Exception {
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "request-order",
            DumpScope.PRIMARY_KEYS,
            new TableId("source", "appdb", "widgets"),
            schema(),
            List.of("1"));
    TestTransaction checkpointTransaction = transaction("tx-order", 1, 1);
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
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-o"),
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-o")),
                List.of(),
                checkpointTransaction.events(),
                checkpointTransaction));

    // Part A: sink failure must prevent onRequestBatch from firing in both pump modes.
    for (boolean runLoop : new boolean[] {false, true}) {
      List<String> events = new ArrayList<>();
      AtomicBoolean stop = new AtomicBoolean(false);
      RuntimeLoopObserver<TestTransaction> observer =
          new RuntimeLoopObserver<>() {
            @Override
            public void onRequestBatch(ScheduledRequestBatch<TestTransaction> ignored) {
              events.add("observer");
              stop.set(true);
            }
          };
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              new FakeRuntime(List.of()),
              rows -> {
                events.add("sink");
                throw new IllegalStateException("sink boom");
              },
              new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
              observer,
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(streamingPump, observer, Duration.ofSeconds(1), stop);
      FakeCoordinator coordinator = new FakeCoordinator(List.of(batch));

      assertThatThrownBy(
              () -> {
                if (runLoop) {
                  pump.runUntilStopped(coordinator, "streaming");
                } else {
                  pump.processPendingRequests(coordinator, Duration.ofMillis(5));
                }
              })
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("sink boom");
      assertThat(events).containsExactly("sink");
    }

    // Part B: acknowledge failure must prevent onRequestBatch from firing in both pump modes.
    for (boolean runLoop : new boolean[] {false, true}) {
      List<String> events = new ArrayList<>();
      AtomicBoolean stop = new AtomicBoolean(false);
      RuntimeLoopObserver<TestTransaction> observer =
          new RuntimeLoopObserver<>() {
            @Override
            public void onRequestBatch(ScheduledRequestBatch<TestTransaction> ignored) {
              events.add("observer");
              stop.set(true);
            }
          };
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              new FakeRuntime(List.of()),
              rows -> events.add("sink"),
              new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
              observer,
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(streamingPump, observer, Duration.ofSeconds(1), stop);
      DumpRequestCoordinator<TestTransaction> failingAckCoordinator =
          new DumpRequestCoordinator<>() {
            private boolean returned;

            @Override
            public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
              if (returned) {
                return Optional.empty();
              }
              returned = true;
              return Optional.of(batch);
            }

            @Override
            public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> b) {
              events.add("ack");
              throw new IllegalStateException("ack boom");
            }

            @Override
            public int pendingRequestCount() {
              return returned ? 0 : 1;
            }
          };

      assertThatThrownBy(
              () -> {
                if (runLoop) {
                  pump.runUntilStopped(failingAckCoordinator, "streaming");
                } else {
                  pump.processPendingRequests(failingAckCoordinator, Duration.ofMillis(5));
                }
              })
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("ack boom");
      assertThat(events).containsExactly("sink", "ack");
    }

    // Part C: success path runs sink -> ack -> observer in order.
    List<String> successOrder = new ArrayList<>();
    AtomicBoolean stop = new AtomicBoolean(false);
    RuntimeLoopObserver<TestTransaction> observer =
        new RuntimeLoopObserver<>() {
          @Override
          public void onRequestBatch(ScheduledRequestBatch<TestTransaction> ignored) {
            successOrder.add("observer");
            stop.set(true);
          }
        };
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            new FakeRuntime(List.of()),
            rows -> successOrder.add("sink"),
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            observer,
            NoopTap.INSTANCE);
    RuntimeRequestPump<TestTransaction> pump =
        new RuntimeRequestPump<>(streamingPump, observer, Duration.ofSeconds(1), stop);
    DumpRequestCoordinator<TestTransaction> recordingCoordinator =
        new DumpRequestCoordinator<>() {
          private boolean returned;

          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            if (returned) {
              return Optional.empty();
            }
            returned = true;
            return Optional.of(batch);
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> b) {
            successOrder.add("ack");
          }

          @Override
          public int pendingRequestCount() {
            return returned ? 0 : 1;
          }
        };
    pump.runUntilStopped(recordingCoordinator, "streaming");
    assertThat(successOrder).containsExactly("sink", "ack", "observer");
  }

  @Test
  void pendingRequestCountTrackerRefreshesImmediatelyWhenNanoTimeIsNegativeAndAcrossWraparound() {
    java.util.concurrent.atomic.AtomicLong clock =
        new java.util.concurrent.atomic.AtomicLong(-1_000_000_000L);
    java.util.concurrent.atomic.AtomicInteger pending =
        new java.util.concurrent.atomic.AtomicInteger(2);
    List<Integer> observedCounts = new ArrayList<>();
    RuntimeLoopObserver<TestTransaction> observer =
        new RuntimeLoopObserver<>() {
          @Override
          public void onPendingRequestCountChanged(int count) {
            observedCounts.add(count);
          }
        };
    DumpRequestCoordinator<TestTransaction> coordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            return Optional.empty();
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return pending.get();
          }
        };

    var tracker =
        new RuntimeRequestPump.PendingRequestCountTracker<>(
            coordinator, observer, Duration.ofMillis(10), clock::get);

    // First refresh must fire immediately even when nanoTime starts negative.
    tracker.refreshIfDue();
    assertThat(observedCounts).containsExactly(2);

    // Not due yet at +5ms.
    pending.set(3);
    clock.addAndGet(Duration.ofMillis(5).toNanos());
    tracker.refreshIfDue();
    assertThat(observedCounts).containsExactly(2);

    // Due at +10ms total.
    clock.addAndGet(Duration.ofMillis(5).toNanos());
    tracker.refreshIfDue();
    assertThat(observedCounts).containsExactly(2, 3);

    // Wraparound across Long.MAX_VALUE -> Long.MIN_VALUE must still respect refresh interval.
    clock.set(Long.MAX_VALUE - Duration.ofMillis(4).toNanos());
    pending.set(4);
    tracker.refreshNow();
    assertThat(observedCounts).containsExactly(2, 3, 4);

    // +3ms (still before wrap, not due yet).
    pending.set(5);
    clock.addAndGet(Duration.ofMillis(3).toNanos());
    tracker.refreshIfDue();
    assertThat(observedCounts).containsExactly(2, 3, 4);

    // +8ms more (crossed Long.MAX_VALUE into negative Long.MIN_VALUE territory, past 10ms interval).
    clock.addAndGet(Duration.ofMillis(8).toNanos());
    tracker.refreshIfDue();
    assertThat(observedCounts).containsExactly(2, 3, 4, 5);
  }

  @Test
  void inWindowLogTransactionsFlushPerTxWithoutAdvancingCheckpointUntilHighCompletes()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema = schema();
    TableId tableId = schema.tableId();
    io.github.aandreakis.dblog.core.reconcile.Chunk chunk =
        io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
            "req-pin",
            tableId.displayName(),
            schema,
            null,
            List.of(Map.of("id", 1), Map.of("id", 2), Map.of("id", 3)),
            "3",
            true);
    io.github.aandreakis.dblog.core.reconcile.WatermarkWindow window =
        new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
            new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-pin"),
            new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-pin"));

    TestTransaction txLw =
        new TestTransaction(
            "tx-lw",
            new ComparablePosition(1),
            List.of(watermarkEvent(tableId, "lw-pin", 1)));
    TestTransaction txMid1 =
        new TestTransaction(
            "tx-mid-1",
            new ComparablePosition(2),
            List.of(logUpdateEvent(tableId, 1, 2)));
    TestTransaction txMid2 =
        new TestTransaction(
            "tx-mid-2",
            new ComparablePosition(3),
            List.of(logInsertEvent(tableId, 99, 3)));
    TestTransaction txHw =
        new TestTransaction(
            "tx-hw",
            new ComparablePosition(4),
            List.of(watermarkEvent(tableId, "hw-pin", 4)));

    List<TestTransaction> acknowledged = new ArrayList<>();
    Deque<TestTransaction> queue = new ArrayDeque<>(List.of(txLw, txMid1, txMid2, txHw));
    io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<TestTransaction> runtime =
        windowRuntime(schema, Optional.of(chunk), Optional.of(schema.primaryKeyTupleFromLiteral("3")), window, queue, acknowledged);

    List<Integer> ackCountsDuringSinkAppends = new ArrayList<>();
    List<Boolean> activeChunkDuringSinkAppends = new ArrayList<>();
    List<List<ChangeEvent>> sinkBatches = new ArrayList<>();
    List<String> observedInWindowTxs = new ArrayList<>();

    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(tempDir.resolve("pin-state"))) {
      DumpRequest request = new DumpRequest("req-pin", DumpScope.TABLE, tableId, List.of());
      stateStore.dumpRequests().upsert(request);

      ChangeEventSink inspectingSink =
          events -> {
            ackCountsDuringSinkAppends.add(acknowledged.size());
            activeChunkDuringSinkAppends.add(
                stateStore
                    .dumpProgress()
                    .load("req-pin", tableId.displayName())
                    .map(io.github.aandreakis.dblog.core.request.DumpTableProgress::hasActiveChunk)
                    .orElse(false));
            sinkBatches.add(List.copyOf(events));
          };

      RuntimeLoopObserver<TestTransaction> observer =
          new RuntimeLoopObserver<>() {
            @Override
            public void onInWindowLogBatch(
                String requestId,
                TableId activeTableId,
                TestTransaction transaction,
                List<ChangeEvent> logEvents) {
              observedInWindowTxs.add(requestId + ":" + transaction.transactionId());
            }
          };

      var dumpCoord =
          new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              staticChunkReader(Optional.of(chunk), Optional.of(schema.primaryKeyTupleFromLiteral("3"))),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
              Duration.ofSeconds(1),
              Duration.ofSeconds(5),
              Duration.ofMillis(1),
              NoopTap.INSTANCE);
      var repairCoord =
          new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtime,
              staticChunkReader(Optional.empty(), Optional.empty()),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
              Duration.ofSeconds(1),
              Duration.ofSeconds(5),
              Duration.ofMillis(1),
              NoopTap.INSTANCE);
      var coordinator =
          new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-pin",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              repairCoord,
              () -> List.of(schema),
              10,
              NoopTap.INSTANCE);

      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              runtime,
              inspectingSink,
              new CheckpointFlushPolicy(1, Duration.ofMillis(1)),
              observer,
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(
              streamingPump, observer, Duration.ofMillis(5), new AtomicBoolean(false));

      pump.processPendingRequests(coordinator, Duration.ofMillis(5));

      // Three distinct sink batches: [LOG:1], [LOG:99], then [SELECT:2, SELECT:3] at HIGH.
      assertThat(sinkBatches).hasSize(3);
      assertThat(sinkBatches.get(0))
          .extracting(e -> e.captureOrigin() + ":" + e.primaryKey().get("id"))
          .containsExactly("LOG:1");
      assertThat(sinkBatches.get(1))
          .extracting(e -> e.captureOrigin() + ":" + e.primaryKey().get("id"))
          .containsExactly("LOG:99");
      assertThat(sinkBatches.get(2))
          .extracting(e -> e.captureOrigin() + ":" + e.primaryKey().get("id"))
          .containsExactly("SELECT:2", "SELECT:3");
      assertThat(observedInWindowTxs).containsExactly("req-pin:tx-mid-1", "req-pin:tx-mid-2");

      // Strict Checkpoint Pinning Invariant: 0 acknowledgements during ALL 3 sink appends,
      // and activeChunk remained true until acknowledgeCompletedBatch ran AFTER SELECT flush!
      assertThat(ackCountsDuringSinkAppends).containsExactly(0, 0, 0);
      assertThat(activeChunkDuringSinkAppends).containsExactly(true, true, true);
      assertThat(acknowledged).extracting(TestTransaction::transactionId).containsExactly("tx-hw");
      assertThat(
              stateStore
                  .dumpProgress()
                  .load("req-pin", tableId.displayName())
                  .orElseThrow()
                  .hasActiveChunk())
          .isFalse();
      assertThat(stateStore.dumpRequests().loadStatus("req-pin").orElseThrow().state())
          .isEqualTo(io.github.aandreakis.dblog.core.request.DumpRequestState.COMPLETED);
    }
  }

  @Test
  void midWindowSinkFailureLeavesCheckpointPinnedAndActiveChunkIntactAndAllCollidedChunkSkipsEmptySelectAppend()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema = schema();
    TableId tableId = schema.tableId();
    io.github.aandreakis.dblog.core.reconcile.Chunk chunk =
        io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
            "req-fail",
            tableId.displayName(),
            schema,
            null,
            List.of(Map.of("id", 1)),
            "1",
            true);
    io.github.aandreakis.dblog.core.reconcile.WatermarkWindow window =
        new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
            new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-f"),
            new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-f"));

    TestTransaction txLw =
        new TestTransaction("tx-lw", new ComparablePosition(1), List.of(watermarkEvent(tableId, "lw-f", 1)));
    TestTransaction txMid1 =
        new TestTransaction("tx-mid-1", new ComparablePosition(2), List.of(logUpdateEvent(tableId, 1, 2)));
    TestTransaction txMid2 =
        new TestTransaction("tx-mid-2", new ComparablePosition(3), List.of(logInsertEvent(tableId, 99, 3)));
    TestTransaction txHw =
        new TestTransaction("tx-hw", new ComparablePosition(4), List.of(watermarkEvent(tableId, "hw-f", 4)));

    // Part A: mid-window sink failure on tx-mid-2 keeps checkpoint pinned and active chunk intact.
    List<TestTransaction> acksA = new ArrayList<>();
    var runtimeA =
        windowRuntime(
            schema,
            Optional.of(chunk),
            Optional.of(schema.primaryKeyTupleFromLiteral("1")),
            window,
            new ArrayDeque<>(List.of(txLw, txMid1, txMid2, txHw)),
            acksA);
    int[] sinkCalls = {0};
    ChangeEventSink failingOnSecondSink =
        events -> {
          if (++sinkCalls[0] == 2) {
            throw new IllegalStateException("simulated mid-window target failure");
          }
        };
    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(tempDir.resolve("fail-mid"))) {
      stateStore.dumpRequests().upsert(new DumpRequest("req-fail", DumpScope.TABLE, tableId, List.of()));
      var dumpCoord =
          new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtimeA,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              staticChunkReader(Optional.of(chunk), Optional.of(schema.primaryKeyTupleFromLiteral("1"))),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
              Duration.ofSeconds(1),
              Duration.ofSeconds(5),
              Duration.ofMillis(1),
              NoopTap.INSTANCE);
      var coordinator =
          new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-fail",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
                  "PostgreSQL",
                  "transaction",
                  runtimeA,
                  staticChunkReader(Optional.empty(), Optional.empty()),
                  new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
                  Duration.ofSeconds(1),
                  Duration.ofSeconds(5),
                  Duration.ofMillis(1),
                  NoopTap.INSTANCE),
              () -> List.of(schema),
              10,
              NoopTap.INSTANCE);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              runtimeA,
              failingOnSecondSink,
              new CheckpointFlushPolicy(1, Duration.ofMillis(1)),
              RuntimeLoopObserver.noop(),
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(
              streamingPump, RuntimeLoopObserver.noop(), Duration.ofMillis(5), new AtomicBoolean(false));

      assertThatThrownBy(() -> pump.processPendingRequests(coordinator, Duration.ofMillis(5)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("simulated mid-window target failure");
      assertThat(acksA).isEmpty();
      assertThat(
              stateStore
                  .dumpProgress()
                  .load("req-fail", tableId.displayName())
                  .orElseThrow()
                  .hasActiveChunk())
          .isTrue();
    }

    // Part B: 100%-collided chunk skips empty final sink append at HIGH, still acks and completes.
    List<TestTransaction> acksB = new ArrayList<>();
    var runtimeB =
        windowRuntime(
            schema,
            Optional.of(chunk),
            Optional.of(schema.primaryKeyTupleFromLiteral("1")),
            window,
            new ArrayDeque<>(List.of(txLw, txMid1, txHw)),
            acksB);
    RecordingSink sinkB = new RecordingSink();
    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(tempDir.resolve("all-collided"))) {
      stateStore.dumpRequests().upsert(new DumpRequest("req-fail", DumpScope.TABLE, tableId, List.of()));
      var dumpCoord =
          new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtimeB,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              staticChunkReader(Optional.of(chunk), Optional.of(schema.primaryKeyTupleFromLiteral("1"))),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
              Duration.ofSeconds(1),
              Duration.ofSeconds(5),
              Duration.ofMillis(1),
              NoopTap.INSTANCE);
      var coordinator =
          new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-coll",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
                  "PostgreSQL",
                  "transaction",
                  runtimeB,
                  staticChunkReader(Optional.empty(), Optional.empty()),
                  new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
                  Duration.ofSeconds(1),
                  Duration.ofSeconds(5),
                  Duration.ofMillis(1),
                  NoopTap.INSTANCE),
              () -> List.of(schema),
              10,
              NoopTap.INSTANCE);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              runtimeB,
              sinkB,
              new CheckpointFlushPolicy(1, Duration.ofMillis(1)),
              RuntimeLoopObserver.noop(),
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(
              streamingPump, RuntimeLoopObserver.noop(), Duration.ofMillis(5), new AtomicBoolean(false));

      pump.processPendingRequests(coordinator, Duration.ofMillis(5));

      assertThat(sinkB.batches).hasSize(1);
      assertThat(sinkB.batches.getFirst()).singleElement().satisfies(
          e -> assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG));
      assertThat(acksB).extracting(TestTransaction::transactionId).containsExactly("tx-hw");
      assertThat(stateStore.dumpRequests().loadStatus("req-fail").orElseThrow().state())
          .isEqualTo(io.github.aandreakis.dblog.core.request.DumpRequestState.COMPLETED);
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedDrainsLiveCdcAndAdvancesCheckpointDuringWindowTimeoutDeferral()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema = schema();
    TableId tableId = schema.tableId();
    io.github.aandreakis.dblog.core.reconcile.Chunk chunk =
        io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
            "req-defer-live",
            tableId.displayName(),
            schema,
            null,
            List.of(Map.of("id", 1)),
            "1",
            true);

    TestTransaction liveDuringBackoff =
        new TestTransaction("tx-live-backoff", new ComparablePosition(10), List.of(logInsertEvent(tableId, 50, 10)));
    List<TestTransaction> acknowledged = new ArrayList<>();
    Deque<TestTransaction> queue = new ArrayDeque<>();
    java.util.concurrent.atomic.AtomicInteger windowAttempt = new java.util.concurrent.atomic.AtomicInteger();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    AtomicBoolean liveDrainedDuringBackoff = new AtomicBoolean(false);

    io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<TestTransaction> runtime =
        new io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<>() {
          @Override
          public String currentRunId() {
            return "run-defer";
          }

          @Override
          public <T> T executeChunkRead(
              TableId table,
              io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
              io.github.aandreakis.dblog.adapter.api.ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("1"));
            return bound;
          }

          @Override
          public <T> io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<T>
              executeChunkReadInWatermarkWindow(
                  TableId table,
                  io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
                  io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork<T> work) {
            int n = windowAttempt.incrementAndGet();
            io.github.aandreakis.dblog.core.reconcile.WatermarkWindow w =
                new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-d-" + n),
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-d-" + n));
            if (n == 1) {
              // Attempt 1 times out without LW/HW. Enqueue live tx after Attempt 1 times out.
            } else {
              assertThat(liveDrainedDuringBackoff.get())
                  .as("live CDC must drain and advance checkpoint before Attempt 2 opens")
                  .isTrue();
              queue.addLast(
                  new TestTransaction(
                      "tx-lw-2", new ComparablePosition(20), List.of(watermarkEvent(tableId, "lw-d-2", 20))));
              queue.addLast(
                  new TestTransaction(
                      "tx-hw-2", new ComparablePosition(21), List.of(watermarkEvent(tableId, "hw-d-2", 21))));
            }
            @SuppressWarnings("unchecked")
            T val = (T) Optional.of(chunk);
            return new io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<>(val, w);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            TestTransaction next = queue.pollFirst();
            if (next != null) {
              return Optional.of(next);
            }
            if (windowAttempt.get() >= 2 && acknowledged.stream().anyMatch(t -> "tx-hw-2".equals(t.transactionId()))) {
              stopRequested.set(true);
            }
            return Optional.empty();
          }

          @Override
          public void acknowledge(TestTransaction transaction) {
            acknowledged.add(transaction);
            if ("tx-live-backoff".equals(transaction.transactionId())) {
              liveDrainedDuringBackoff.set(true);
            }
          }
        };

    // Enqueue the live tx right when the first window aborts so it arrives during the deferral gap.
    io.github.aandreakis.dblog.tap.Tap abortTriggerTap =
        new io.github.aandreakis.dblog.tap.Tap() {
          @Override public void onSinkBatchStart() {}
          @Override public void onSinkBatchCommit() {}
          @Override public void onSinkEvent(ChangeEvent event, String sinkName) {}
          @Override public void onCdcBatch(List<ChangeEvent> events) {}
          @Override public void onWatermarkWritten(WatermarkLevel level, io.github.aandreakis.dblog.core.model.WatermarkToken token) {}
          @Override public void onWatermarkReceived(WatermarkLevel level, io.github.aandreakis.dblog.core.model.WatermarkToken token, SourcePosition lsn) {}
          @Override public void onChunkSelected(String requestId, io.github.aandreakis.dblog.core.reconcile.Chunk c) {}
          @Override public void onChunkCollision(io.github.aandreakis.dblog.core.schema.TableSchema s, io.github.aandreakis.dblog.core.model.ImmutableRowImage removedRow, ChangeEvent cause) {}
          @Override public void onChunkCompleted(String requestId, io.github.aandreakis.dblog.core.reconcile.Chunk c, List<ChangeEvent> emittedEvents, SourcePosition hwLsn) {}
          @Override public void onCheckpointAdvanced(SourcePosition position, int bufferedEvents, String reason) {}
          @Override public void onRequestTransition(String requestId, DumpScope scope, TableId table, io.github.aandreakis.dblog.core.request.DumpRequestState previous, io.github.aandreakis.dblog.core.request.DumpRequestState current, String reason) {}
          @Override public void onError(String exceptionClass, String message, Map<String, Object> context) {}
          @Override
          public void onChunkAborted() {
            if (windowAttempt.get() == 1 && !liveDrainedDuringBackoff.get() && queue.isEmpty()) {
              queue.addLast(liveDuringBackoff);
            }
          }
        };

    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(tempDir.resolve("defer-live"))) {
      stateStore.dumpRequests().upsert(new DumpRequest("req-defer-live", DumpScope.TABLE, tableId, List.of()));
      var dumpCoord =
          new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              staticChunkReader(Optional.of(chunk), Optional.of(schema.primaryKeyTupleFromLiteral("1"))),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(abortTriggerTap),
              Duration.ofMillis(40),
              Duration.ofMillis(200),
              Duration.ofMillis(2),
              abortTriggerTap);
      var coordinator =
          new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-defer",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
                  "PostgreSQL",
                  "transaction",
                  runtime,
                  staticChunkReader(Optional.empty(), Optional.empty()),
                  new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(abortTriggerTap),
                  Duration.ofMillis(40),
                  Duration.ofMillis(200),
                  Duration.ofMillis(2),
                  abortTriggerTap),
              () -> List.of(schema),
              10,
              abortTriggerTap);
      RecordingSink sink = new RecordingSink();
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              runtime,
              sink,
              new CheckpointFlushPolicy(1, Duration.ofMillis(1)),
              RuntimeLoopObserver.noop(),
              abortTriggerTap);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(
              streamingPump, RuntimeLoopObserver.noop(), Duration.ofMillis(5), stopRequested);

      pump.runUntilStopped(coordinator, "runtime-streaming");

      assertThat(liveDrainedDuringBackoff.get()).isTrue();
      assertThat(acknowledged)
          .extracting(TestTransaction::transactionId)
          .containsExactly("tx-live-backoff", "tx-hw-2");
      assertThat(stateStore.dumpRequests().loadStatus("req-defer-live").orElseThrow().state())
          .isEqualTo(io.github.aandreakis.dblog.core.request.DumpRequestState.COMPLETED);
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedFailsHardOnMidWindowTableSinkFailureWithPinnedCheckpointCleanTapAndZeroMetrics()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema = schema();
    TableId tableId = schema.tableId();
    io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailure fkFailure =
        new io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailure(
            io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailureType.TARGET_OPERATION_FAILED,
            tableId,
            tableId,
            null,
            List.of("id"),
            List.of("id"),
            null,
            null,
            null,
            null,
            "foreign key constraint violation",
            "dump parent table before child table");
    io.github.aandreakis.dblog.sink.jdbc.TargetApplyOperationException fkException =
        new io.github.aandreakis.dblog.sink.jdbc.TargetApplyOperationException(
            fkFailure,
            "FK violation 23503",
            new java.sql.SQLException("violates foreign key constraint", "23503"));
    io.github.aandreakis.dblog.sink.jdbc.TargetApplyContractException contractException =
        new io.github.aandreakis.dblog.sink.jdbc.TargetApplyContractException(
            new io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailure(
                io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailureType.TARGET_TABLE_MISSING,
                tableId,
                tableId,
                null,
                List.of("id"),
                List.of(),
                null,
                null,
                null,
                null,
                "target table missing",
                "create target table before starting"),
            "target table missing");

    int idx = 0;
    for (RuntimeException expectedBoom : List.of(fkException, contractException)) {
      idx++;
      String reqId = "req-table-boom-" + idx;
      io.github.aandreakis.dblog.core.reconcile.Chunk chunk =
          io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
              reqId,
              tableId.displayName(),
              schema,
              null,
              List.of(Map.of("id", 1), Map.of("id", 2)),
              "2",
              true);
      io.github.aandreakis.dblog.core.reconcile.WatermarkWindow window =
          new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
              new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-b-" + idx),
              new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-b-" + idx));
      Deque<TestTransaction> queue =
          new ArrayDeque<>(
              List.of(
                  new TestTransaction(
                      "tx-lw",
                      new ComparablePosition(1),
                      List.of(watermarkEvent(tableId, "lw-b-" + idx, 1))),
                  new TestTransaction(
                      "tx-mid-fail",
                      new ComparablePosition(2),
                      List.of(logInsertEvent(tableId, 99, 2))),
                  new TestTransaction(
                      "tx-hw",
                      new ComparablePosition(3),
                      List.of(watermarkEvent(tableId, "hw-b-" + idx, 3)))));
      io.github.aandreakis.dblog.tap.TapConfig tapConfig =
          new io.github.aandreakis.dblog.tap.TapConfig();
      tapConfig.setEnabled(true);
      tapConfig.setQueueCapacity(256);
      io.github.aandreakis.dblog.tap.ActiveTap tap =
          new io.github.aandreakis.dblog.tap.ActiveTap(tapConfig, "run-boom-" + idx, "src-boom");

      List<TestTransaction> acknowledged = new ArrayList<>();
      io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<TestTransaction> runtime =
          new io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<>() {
            @Override
            public String currentRunId() {
              return "run-test";
            }

            @Override
            public <T> T executeChunkRead(
                TableId table,
                io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
                io.github.aandreakis.dblog.adapter.api.ChunkReadWork<T> work) {
              @SuppressWarnings("unchecked")
              T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("2"));
              return bound;
            }

            @Override
            public <T> io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<T>
                executeChunkReadInWatermarkWindow(
                    TableId table,
                    io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
                    io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork<T> work) {
              tap.onWatermarkWritten(io.github.aandreakis.dblog.tap.Tap.WatermarkLevel.LOW, window.low());
              tap.onWatermarkWritten(io.github.aandreakis.dblog.tap.Tap.WatermarkLevel.HIGH, window.high());
              @SuppressWarnings("unchecked")
              T value = (T) Optional.of(chunk);
              return new io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<>(value, window);
            }

            @Override
            public Optional<TestTransaction> readPendingTransaction() {
              return Optional.ofNullable(queue.pollFirst());
            }

            @Override
            public void acknowledge(TestTransaction transaction) {
              acknowledged.add(transaction);
            }
          };

      io.micrometer.core.instrument.simple.SimpleMeterRegistry meterRegistry =
          new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
      io.github.aandreakis.dblog.runtime.observer.ObservabilityRuntimeLoopObserver<TestTransaction>
          observer =
              new io.github.aandreakis.dblog.runtime.observer.ObservabilityRuntimeLoopObserver<>(
                  new io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability(),
                  "postgres",
                  meterRegistry);

      ChangeEventSink failingSink =
          events -> {
            throw expectedBoom;
          };

      try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
          new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(
              tempDir.resolve("table-hard-sink-" + idx))) {
        stateStore.dumpRequests().upsert(new DumpRequest(reqId, DumpScope.TABLE, tableId, List.of()));
        var dumpCoord =
            new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
                "PostgreSQL",
                "transaction",
                runtime,
                stateStore.dumpProgress(),
                stateStore.schemas(),
                staticChunkReader(
                    Optional.of(chunk), Optional.of(schema.primaryKeyTupleFromLiteral("2"))),
                new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(tap),
                Duration.ofMillis(200),
                Duration.ofMillis(500),
                Duration.ofMillis(2),
                tap);
        var coordinator =
            new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
                "PostgreSQL",
                "src-boom",
                stateStore.dumpRequests(),
                stateStore.schemas(),
                dumpCoord,
                new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
                    "PostgreSQL",
                    "transaction",
                    runtime,
                    staticChunkReader(Optional.empty(), Optional.empty()),
                    new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(tap),
                    Duration.ofMillis(200),
                    Duration.ofMillis(500),
                    Duration.ofMillis(2),
                    tap),
                () -> List.of(schema),
                10,
                tap);
        RuntimeStreamingPump<TestTransaction> streamingPump =
            new RuntimeStreamingPump<>(
                runtime,
                failingSink,
                new CheckpointFlushPolicy(1, Duration.ofMillis(1)),
                observer,
                tap);
        RuntimeRequestPump<TestTransaction> pump =
            new RuntimeRequestPump<>(
                streamingPump, observer, Duration.ofMillis(5), new AtomicBoolean(false));

        assertThatThrownBy(() -> pump.runUntilStopped(coordinator, "runtime-streaming"))
            .isSameAs(expectedBoom);
        assertThat(acknowledged).isEmpty();
        assertThat(stateStore.dumpRequests().loadStatus(reqId).orElseThrow().state())
            .isEqualTo(io.github.aandreakis.dblog.core.request.DumpRequestState.ACTIVE);

        // Metrics must NOT record the failed mid-window transaction.
        assertThat(
                meterRegistry
                    .find("dblog.transactions.processed")
                    .tag("stage", "request-batch")
                    .counter())
            .isNull();
        assertThat(
                meterRegistry
                    .find("dblog.events.processed")
                    .tag("stage", "request-batch")
                    .counter())
            .isNull();
        assertThat(
                meterRegistry
                    .find("dblog.dump.rows.emitted.total")
                    .tag("origin", "LOG")
                    .counter())
            .isNull();

        // Verify ActiveTap emitted chunk.selected(chunk_id=1) before failing and reset chunk state.
        tap.onSinkBatchStart();
        tap.onSinkEvent(logInsertEvent(tableId, 777, 10), "probe");
        tap.onSinkBatchCommit();
        List<com.fasterxml.jackson.databind.JsonNode> tapEvents =
            io.github.aandreakis.dblog.tap.TapTestSupport.drainEvents(tap);
        assertThat(tapEvents)
            .anySatisfy(
                node -> {
                  assertThat(node.path("kind").asText()).isEqualTo("chunk.selected");
                  assertThat(node.path("chunk_id").asInt()).isEqualTo(1);
                });
        com.fasterxml.jackson.databind.JsonNode probeSinkEvent =
            tapEvents.stream()
                .filter(
                    node ->
                        "sink.event".equals(node.path("kind").asText())
                            && "probe".equals(node.path("sink_name").asText()))
                .findFirst()
                .orElse(null);
        assertThat(probeSinkEvent).isNotNull();
        assertThat(
                probeSinkEvent.path("chunk_id").isMissingNode()
                    || probeSinkEvent.path("chunk_id").isNull())
            .as("ActiveTap currentChunkId must be reset after mid-window sink failure")
            .isTrue();
      }
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedFailsHardOnMidWindowPrimaryKeysIllegalArgumentExceptionWithoutMarkingRequestFailed()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema = schema();
    TableId tableId = schema.tableId();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "req-pk-iae", DumpScope.PRIMARY_KEYS, tableId, schema, List.of("1"));
    io.github.aandreakis.dblog.core.reconcile.Chunk chunk =
        io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
            "req-pk-iae",
            tableId.displayName(),
            schema,
            null,
            List.of(Map.of("id", 1)),
            "1",
            true);
    io.github.aandreakis.dblog.core.reconcile.WatermarkWindow window =
        new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
            new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-pk-iae"),
            new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-pk-iae"));
    Deque<TestTransaction> queue =
        new ArrayDeque<>(
            List.of(
                new TestTransaction(
                    "tx-lw",
                    new ComparablePosition(1),
                    List.of(watermarkEvent(tableId, "lw-pk-iae", 1))),
                new TestTransaction(
                    "tx-mid-iae",
                    new ComparablePosition(2),
                    List.of(logInsertEvent(tableId, 99, 2))),
                new TestTransaction(
                    "tx-hw",
                    new ComparablePosition(3),
                    List.of(watermarkEvent(tableId, "hw-pk-iae", 3)))));
    io.github.aandreakis.dblog.tap.TapConfig tapConfig =
        new io.github.aandreakis.dblog.tap.TapConfig();
    tapConfig.setEnabled(true);
    tapConfig.setQueueCapacity(256);
    io.github.aandreakis.dblog.tap.ActiveTap tap =
        new io.github.aandreakis.dblog.tap.ActiveTap(tapConfig, "run-pk-iae", "src-pk-iae");

    List<TestTransaction> acknowledged = new ArrayList<>();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<TestTransaction> runtime =
        new io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<>() {
          @Override
          public String currentRunId() {
            return "run-pk-iae";
          }

          @Override
          public <T> T executeChunkRead(
              TableId table,
              io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
              io.github.aandreakis.dblog.adapter.api.ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("1"));
            return bound;
          }

          @Override
          public <T> io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<T>
              executeChunkReadInWatermarkWindow(
                  TableId table,
                  io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
                  io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork<T> work) {
            tap.onWatermarkWritten(io.github.aandreakis.dblog.tap.Tap.WatermarkLevel.LOW, window.low());
            tap.onWatermarkWritten(io.github.aandreakis.dblog.tap.Tap.WatermarkLevel.HIGH, window.high());
            @SuppressWarnings("unchecked")
            T value = (T) Optional.of(chunk);
            return new io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<>(
                value, window);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            TestTransaction next = queue.pollFirst();
            if (next == null) {
              stopRequested.set(true);
            }
            return Optional.ofNullable(next);
          }

          @Override
          public void acknowledge(TestTransaction transaction) {
            acknowledged.add(transaction);
          }
        };

    io.micrometer.core.instrument.simple.SimpleMeterRegistry meterRegistry =
        new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
    io.github.aandreakis.dblog.runtime.observer.ObservabilityRuntimeLoopObserver<TestTransaction>
        observer =
            new io.github.aandreakis.dblog.runtime.observer.ObservabilityRuntimeLoopObserver<>(
                new io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability(),
                "postgres",
                meterRegistry);

    IllegalArgumentException sinkIae =
        new IllegalArgumentException("sink rejected invalid payload column");
    ChangeEventSink failingSink =
        events -> {
          throw sinkIae;
        };

    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(
            tempDir.resolve("pk-hard-iae"))) {
      stateStore.dumpRequests().upsert(request);
      var dumpCoord =
          new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              staticChunkReader(Optional.empty(), Optional.empty()),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(tap),
              Duration.ofMillis(200),
              Duration.ofMillis(500),
              Duration.ofMillis(2),
              tap);
      var repairCoord =
          new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtime,
              staticChunkReader(Optional.of(chunk), Optional.empty()),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(tap),
              Duration.ofMillis(200),
              Duration.ofMillis(500),
              Duration.ofMillis(2),
              tap);
      var coordinator =
          new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "src-pk-iae",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              repairCoord,
              () -> List.of(schema),
              10,
              tap);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              runtime,
              failingSink,
              new CheckpointFlushPolicy(1, Duration.ofMillis(1)),
              observer,
              tap);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(
              streamingPump, observer, Duration.ofMillis(5), stopRequested);

      assertThatThrownBy(() -> pump.runUntilStopped(coordinator, "runtime-streaming"))
          .isSameAs(sinkIae);
      assertThat(acknowledged).isEmpty();
      assertThat(stateStore.dumpRequests().loadStatus("req-pk-iae").orElseThrow().state())
          .as("mid-window sink IllegalArgumentException must NOT mark PRIMARY_KEYS request FAILED")
          .isEqualTo(io.github.aandreakis.dblog.core.request.DumpRequestState.ACTIVE);

      // Metrics must NOT record the failed mid-window transaction.
      assertThat(
              meterRegistry
                  .find("dblog.transactions.processed")
                  .tag("stage", "request-batch")
                  .counter())
          .isNull();
      assertThat(
              meterRegistry
                  .find("dblog.events.processed")
                  .tag("stage", "request-batch")
                  .counter())
          .isNull();
      assertThat(
              meterRegistry
                  .find("dblog.dump.rows.emitted.total")
                  .tag("origin", "LOG")
                  .counter())
          .isNull();

      // Verify ActiveTap emitted chunk.selected(chunk_id=1) before failing and reset chunk state.
      tap.onSinkBatchStart();
      tap.onSinkEvent(logInsertEvent(tableId, 888, 10), "probe");
      tap.onSinkBatchCommit();
      List<com.fasterxml.jackson.databind.JsonNode> tapEvents =
          io.github.aandreakis.dblog.tap.TapTestSupport.drainEvents(tap);
      assertThat(tapEvents)
          .anySatisfy(
              node -> {
                assertThat(node.path("kind").asText()).isEqualTo("chunk.selected");
                assertThat(node.path("chunk_id").asInt()).isEqualTo(1);
              });
      com.fasterxml.jackson.databind.JsonNode probeSinkEvent =
          tapEvents.stream()
              .filter(
                  node ->
                      "sink.event".equals(node.path("kind").asText())
                          && "probe".equals(node.path("sink_name").asText()))
              .findFirst()
              .orElse(null);
      assertThat(probeSinkEvent).isNotNull();
      assertThat(
              probeSinkEvent.path("chunk_id").isMissingNode()
                  || probeSinkEvent.path("chunk_id").isNull())
          .isTrue();
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedMidWindowRuntimeReopenDoesNotDoubleFlushAndRecoversCleanly()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema = schema();
    TableId tableId = schema.tableId();
    io.github.aandreakis.dblog.core.reconcile.Chunk chunk =
        io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
            "req-reopen",
            tableId.displayName(),
            schema,
            null,
            List.of(Map.of("id", 1)),
            "1",
            true);

    java.util.concurrent.atomic.AtomicReference<String> runId =
        new java.util.concurrent.atomic.AtomicReference<>("run-1");
    java.util.concurrent.atomic.AtomicInteger windowAttempt =
        new java.util.concurrent.atomic.AtomicInteger();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    Deque<TestTransaction> queue = new ArrayDeque<>();
    List<TestTransaction> acknowledged = new ArrayList<>();
    List<ChangeEvent> flushedEvents = new ArrayList<>();

    io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<TestTransaction> runtime =
        new io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<>() {
          @Override
          public String currentRunId() {
            return runId.get();
          }

          @Override
          public <T> T executeChunkRead(
              TableId table,
              io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
              io.github.aandreakis.dblog.adapter.api.ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("1"));
            return bound;
          }

          @Override
          public <T> io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<T>
              executeChunkReadInWatermarkWindow(
                  TableId table,
                  io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
                  io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork<T> work) {
            int attempt = windowAttempt.incrementAndGet();
            io.github.aandreakis.dblog.core.reconcile.WatermarkWindow window =
                new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-r-" + attempt),
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-r-" + attempt));
            if (attempt == 1) {
              queue.addLast(
                  new TestTransaction(
                      "tx-lw-1",
                      new ComparablePosition(1),
                      List.of(watermarkEvent(tableId, "lw-r-1", 1))));
              queue.addLast(
                  new TestTransaction(
                      "tx-mid-1",
                      new ComparablePosition(2),
                      List.of(logInsertEvent(tableId, 99, 2))));
            } else {
              assertThat(acknowledged)
                  .as("checkpoint must remain pinned after mid-window reopen")
                  .isEmpty();
              // Reopened runtime replays tx-mid-1 from pinned checkpoint alongside new window.
              queue.addLast(
                  new TestTransaction(
                      "tx-lw-2",
                      new ComparablePosition(3),
                      List.of(watermarkEvent(tableId, "lw-r-2", 3))));
              queue.addLast(
                  new TestTransaction(
                      "tx-mid-1-replay",
                      new ComparablePosition(4),
                      List.of(logInsertEvent(tableId, 99, 4))));
              queue.addLast(
                  new TestTransaction(
                      "tx-hw-2",
                      new ComparablePosition(5),
                      List.of(watermarkEvent(tableId, "hw-r-2", 5))));
            }
            @SuppressWarnings("unchecked")
            T val = (T) Optional.of(chunk);
            return new io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<>(val, window);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            TestTransaction next = queue.pollFirst();
            if (next != null) {
              return Optional.of(next);
            }
            if (windowAttempt.get() >= 2
                && acknowledged.stream().anyMatch(t -> "tx-hw-2".equals(t.transactionId()))) {
              stopRequested.set(true);
            }
            return Optional.empty();
          }

          @Override
          public void acknowledge(TestTransaction transaction) {
            acknowledged.add(transaction);
          }
        };

    ChangeEventSink sink =
        events -> {
          flushedEvents.addAll(events);
          // Flip currentRunId right after Attempt 1 flushes tx-mid-1 mid-window.
          if (windowAttempt.get() == 1 && "run-1".equals(runId.get())) {
            runId.set("run-2");
          }
        };

    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(
            tempDir.resolve("reopen-mid-window"))) {
      stateStore
          .dumpRequests()
          .upsert(new DumpRequest("req-reopen", DumpScope.TABLE, tableId, List.of()));
      var dumpCoord =
          new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              staticChunkReader(
                  Optional.of(chunk), Optional.of(schema.primaryKeyTupleFromLiteral("1"))),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
              Duration.ofMillis(100),
              Duration.ofMillis(400),
              Duration.ofMillis(2),
              NoopTap.INSTANCE);
      var coordinator =
          new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "src-reopen",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
                  "PostgreSQL",
                  "transaction",
                  runtime,
                  staticChunkReader(Optional.empty(), Optional.empty()),
                  new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
                  Duration.ofMillis(100),
                  Duration.ofMillis(400),
                  Duration.ofMillis(2),
                  NoopTap.INSTANCE),
              () -> List.of(schema),
              10,
              NoopTap.INSTANCE);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              runtime,
              sink,
              new CheckpointFlushPolicy(1, Duration.ofMillis(1)),
              RuntimeLoopObserver.noop(),
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(
              streamingPump, RuntimeLoopObserver.noop(), Duration.ofMillis(5), stopRequested);

      pump.runUntilStopped(coordinator, "runtime-streaming");

      // Attempt 1 flushed id=99 once, handleAbortedRequestWindow did NOT double-flush it, and
      // Attempt 2 replayed id=99 once plus surviving SELECT row id=1.
      assertThat(flushedEvents)
          .extracting(e -> e.captureOrigin() + ":" + e.primaryKey().get("id"))
          .containsExactly("LOG:99", "LOG:99", "SELECT:1");
      assertThat(acknowledged).extracting(TestTransaction::transactionId).containsExactly("tx-hw-2");
      assertThat(stateStore.dumpRequests().loadStatus("req-reopen").orElseThrow().state())
          .isEqualTo(io.github.aandreakis.dblog.core.request.DumpRequestState.COMPLETED);
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedEscalatesMissingHighToFailedClearsActiveChunkAndKeepsLiveCdcAdvancing()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema = schema();
    TableId tableId = schema.tableId();
    io.github.aandreakis.dblog.core.reconcile.Chunk chunk =
        io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
            "req-escalate",
            tableId.displayName(),
            schema,
            null,
            List.of(Map.of("id", 1)),
            "1",
            true);

    java.util.concurrent.atomic.AtomicInteger windowAttempt =
        new java.util.concurrent.atomic.AtomicInteger();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    Deque<TestTransaction> queue = new ArrayDeque<>();
    List<TestTransaction> acknowledged = new ArrayList<>();
    AtomicBoolean liveEnqueuedAfterFail = new AtomicBoolean(false);

    io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<TestTransaction> runtime =
        new io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<>() {
          @Override
          public String currentRunId() {
            return "run-esc";
          }

          @Override
          public <T> T executeChunkRead(
              TableId table,
              io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
              io.github.aandreakis.dblog.adapter.api.ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("1"));
            return bound;
          }

          @Override
          public <T> io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<T>
              executeChunkReadInWatermarkWindow(
                  TableId table,
                  io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
                  io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork<T> work) {
            int n = windowAttempt.incrementAndGet();
            io.github.aandreakis.dblog.core.reconcile.WatermarkWindow w =
                new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-e-" + n),
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-e-" + n));
            // Never enqueue watermarks so both attempts time out waiting for LOW/HIGH.
            @SuppressWarnings("unchecked")
            T val = (T) Optional.of(chunk);
            return new io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<>(val, w);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            TestTransaction next = queue.pollFirst();
            if (next != null) {
              return Optional.of(next);
            }
            if (acknowledged.stream().anyMatch(t -> "tx-live-post-fail".equals(t.transactionId()))) {
              stopRequested.set(true);
            }
            return Optional.empty();
          }

          @Override
          public void acknowledge(TestTransaction transaction) {
            acknowledged.add(transaction);
          }
        };

    io.github.aandreakis.dblog.tap.Tap transitionTap =
        new io.github.aandreakis.dblog.tap.Tap() {
          @Override public void onSinkBatchStart() {}
          @Override public void onSinkBatchCommit() {}
          @Override public void onSinkEvent(ChangeEvent event, String sinkName) {}
          @Override public void onCdcBatch(List<ChangeEvent> events) {}
          @Override public void onWatermarkWritten(WatermarkLevel level, io.github.aandreakis.dblog.core.model.WatermarkToken token) {}
          @Override public void onWatermarkReceived(WatermarkLevel level, io.github.aandreakis.dblog.core.model.WatermarkToken token, SourcePosition lsn) {}
          @Override public void onChunkSelected(String requestId, io.github.aandreakis.dblog.core.reconcile.Chunk c) {}
          @Override public void onChunkCollision(io.github.aandreakis.dblog.core.schema.TableSchema s, io.github.aandreakis.dblog.core.model.ImmutableRowImage removedRow, ChangeEvent cause) {}
          @Override public void onChunkCompleted(String requestId, io.github.aandreakis.dblog.core.reconcile.Chunk c, List<ChangeEvent> emittedEvents, SourcePosition hwLsn) {}
          @Override public void onCheckpointAdvanced(SourcePosition position, int bufferedEvents, String reason) {}
          @Override public void onError(String exceptionClass, String message, Map<String, Object> context) {}
          @Override public void onChunkAborted() {}
          @Override
          public void onRequestTransition(
              String requestId,
              DumpScope scope,
              TableId table,
              io.github.aandreakis.dblog.core.request.DumpRequestState previous,
              io.github.aandreakis.dblog.core.request.DumpRequestState current,
              String reason) {
            if (current == io.github.aandreakis.dblog.core.request.DumpRequestState.FAILED
                && liveEnqueuedAfterFail.compareAndSet(false, true)) {
              queue.addLast(
                  new TestTransaction(
                      "tx-live-post-fail",
                      new ComparablePosition(50),
                      List.of(logInsertEvent(tableId, 500, 50))));
            }
          }
        };

    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(
            tempDir.resolve("escalate-missing-high"))) {
      stateStore
          .dumpRequests()
          .upsert(new DumpRequest("req-escalate", DumpScope.TABLE, tableId, List.of()));
      var dumpCoord =
          new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              runtime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              staticChunkReader(
                  Optional.of(chunk), Optional.of(schema.primaryKeyTupleFromLiteral("1"))),
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(transitionTap),
              Duration.ofMillis(20),
              Duration.ofMillis(80),
              Duration.ofMillis(2),
              transitionTap);
      var coordinator =
          new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "src-esc",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
                  "PostgreSQL",
                  "transaction",
                  runtime,
                  staticChunkReader(Optional.empty(), Optional.empty()),
                  new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(transitionTap),
                  Duration.ofMillis(20),
                  Duration.ofMillis(80),
                  Duration.ofMillis(2),
                  transitionTap),
              () -> List.of(schema),
              10,
              transitionTap,
              2);
      RecordingSink sink = new RecordingSink();
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              runtime,
              sink,
              new CheckpointFlushPolicy(1, Duration.ofMillis(1)),
              RuntimeLoopObserver.noop(),
              transitionTap);
      RuntimeRequestPump<TestTransaction> pump =
          new RuntimeRequestPump<>(
              streamingPump, RuntimeLoopObserver.noop(), Duration.ofMillis(5), stopRequested);

      pump.runUntilStopped(coordinator, "runtime-streaming");

      assertThat(windowAttempt.get()).isEqualTo(2);
      var status = stateStore.dumpRequests().loadStatus("req-escalate").orElseThrow();
      assertThat(status.state())
          .isEqualTo(io.github.aandreakis.dblog.core.request.DumpRequestState.FAILED);
      assertThat(status.failureReason()).contains("dblog_meta.watermarks");
      assertThat(
              stateStore
                  .dumpProgress()
                  .load("req-escalate", tableId.displayName())
                  .orElseThrow()
                  .hasActiveChunk())
          .as("active chunk progress must be cleared on terminal escalation")
          .isFalse();
      assertThat(acknowledged)
          .extracting(TestTransaction::transactionId)
          .containsExactly("tx-live-post-fail");
      assertThat(sink.batches)
          .flatExtracting(b -> b)
          .extracting(e -> e.primaryKey().get("id"))
          .containsExactly(500);
    }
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

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedRetriesWindowTimeoutWithoutCrashingAndPreservesConsumedLogEvents()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema = schema();
    io.github.aandreakis.dblog.core.reconcile.Chunk chunk =
        io.github.aandreakis.dblog.core.reconcile.Chunk.fromMapRows(
            "req-timeout",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", 1L)),
            "1",
            true);
    ChangeEvent liveEventInAbortedWindow =
        ChangeEventTestFixtures.fromRowMaps(
            schema.tableId(),
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", 99L),
            null,
            Map.of("id", 99L),
            new ComparablePosition(1),
            "tx-aborted-live",
            null);
    TestTransaction abortedLiveTx =
        new TestTransaction("tx-aborted-live", new ComparablePosition(1), List.of(liveEventInAbortedWindow));
    TestTransaction retryCompleteTx =
        new TestTransaction(
            "tx-retry-wm",
            new ComparablePosition(2),
            List.of(
                new ChangeEvent(
                    io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.tableIdFor(
                        schema.tableId().databaseName()),
                    OperationType.WATERMARK,
                    CaptureOrigin.LOG,
                    io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.singletonPrimaryKey(),
                    null,
                    io.github.aandreakis.dblog.core.model.ImmutableRowImage.of(
                        Map.of(
                            io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.TOKEN_COLUMN,
                            "lw-2",
                            io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.RUN_ID_COLUMN,
                            "run-1")),
                    new ComparablePosition(2),
                    "tx-retry-wm",
                    null),
                new ChangeEvent(
                    io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.tableIdFor(
                        schema.tableId().databaseName()),
                    OperationType.WATERMARK,
                    CaptureOrigin.LOG,
                    io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.singletonPrimaryKey(),
                    null,
                    io.github.aandreakis.dblog.core.model.ImmutableRowImage.of(
                        Map.of(
                            io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.TOKEN_COLUMN,
                            "hw-2",
                            io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.RUN_ID_COLUMN,
                            "run-1")),
                    new ComparablePosition(2),
                    "tx-retry-wm",
                    null)));

    java.util.concurrent.atomic.AtomicInteger windowOpens = new java.util.concurrent.atomic.AtomicInteger();
    Deque<TestTransaction> txQueue = new ArrayDeque<>();
    io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<TestTransaction> windowRuntime =
        new io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(
              TableId table,
              io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
              io.github.aandreakis.dblog.adapter.api.ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("1"));
            return bound;
          }

          @Override
          public <T> io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<T>
              executeChunkReadInWatermarkWindow(
                  TableId table,
                  io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
                  io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork<T> work) {
            int attempt = windowOpens.incrementAndGet();
            if (attempt == 1) {
              // Attempt 1 delivers one live user tx, then stalls before HW so the window times out.
              txQueue.addLast(abortedLiveTx);
            } else {
              // Attempt 2 completes cleanly.
              txQueue.addLast(retryCompleteTx);
            }
            @SuppressWarnings("unchecked")
            T value = (T) Optional.of(chunk);
            return new io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<>(
                value,
                new io.github.aandreakis.dblog.core.reconcile.WatermarkWindow(
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("lw-" + attempt),
                    new io.github.aandreakis.dblog.core.model.WatermarkToken("hw-" + attempt)));
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            return Optional.ofNullable(txQueue.pollFirst());
          }

          @Override
          public void acknowledge(TestTransaction transaction) {}

          @Override
          public String currentRunId() {
            return "run-1";
          }
        };

    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(tempDir.resolve("state"))) {
      DumpRequest request = new DumpRequest("req-timeout", DumpScope.TABLE, schema.tableId(), List.of());
      stateStore.dumpRequests().upsert(request);

      io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<TestTransaction> dumpCoord =
          new io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              new io.github.aandreakis.dblog.adapter.api.SourceChunkReader() {
                @Override
                public Optional<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple>
                    tableScanUpperBoundPrimaryKeyTuple(java.sql.Connection c, io.github.aandreakis.dblog.core.schema.TableSchema s) {
                  return Optional.of(s.primaryKeyTupleFromLiteral("1"));
                }
                @Override
                public Optional<io.github.aandreakis.dblog.core.reconcile.Chunk> nextTableChunk(
                    java.sql.Connection c, String j, io.github.aandreakis.dblog.core.schema.TableSchema s,
                    io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple a,
                    io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple b, int cs) {
                  return Optional.of(chunk);
                }
                @Override
                public Optional<io.github.aandreakis.dblog.core.reconcile.Chunk> targetedPrimaryKeyTuples(
                    java.sql.Connection c, String j, io.github.aandreakis.dblog.core.schema.TableSchema s,
                    List<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple> keys) {
                  return Optional.empty();
                }
              },
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
              Duration.ofMillis(25),
              Duration.ofMillis(2),
              NoopTap.INSTANCE);
      io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<TestTransaction> repairCoord =
          new io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              new io.github.aandreakis.dblog.adapter.api.SourceChunkReader() {
                @Override
                public Optional<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple>
                    tableScanUpperBoundPrimaryKeyTuple(java.sql.Connection c, io.github.aandreakis.dblog.core.schema.TableSchema s) {
                  return Optional.empty();
                }
                @Override
                public Optional<io.github.aandreakis.dblog.core.reconcile.Chunk> nextTableChunk(
                    java.sql.Connection c, String j, io.github.aandreakis.dblog.core.schema.TableSchema s,
                    io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple a,
                    io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple b, int cs) {
                  return Optional.empty();
                }
                @Override
                public Optional<io.github.aandreakis.dblog.core.reconcile.Chunk> targetedPrimaryKeyTuples(
                    java.sql.Connection c, String j, io.github.aandreakis.dblog.core.schema.TableSchema s,
                    List<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple> keys) {
                  return Optional.empty();
                }
              },
              new io.github.aandreakis.dblog.core.reconcile.WindowReconciler(NoopTap.INSTANCE),
              Duration.ofMillis(25),
              Duration.ofMillis(2),
              NoopTap.INSTANCE);

      io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<TestTransaction> reqCoord =
          new io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              repairCoord,
              () -> List.of(schema),
              100,
              NoopTap.INSTANCE);

      RecordingSink sink = new RecordingSink();
      AtomicBoolean stopRequested = new AtomicBoolean(false);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              windowRuntime,
              sink,
              new BufferedCheckpointDispatcher<>(
                  windowRuntime,
                  new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
                  RuntimeLoopObserver.noop(),
                  NoopTap.INSTANCE),
              RuntimeLoopObserver.noop(),
              Duration.ofMillis(2),
              Duration.ofSeconds(5),
              stopRequested,
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> requestPump =
          new RuntimeRequestPump<>(
              streamingPump,
              new RuntimeLoopObserver<>() {
                @Override
                public void onRequestBatch(ScheduledRequestBatch<TestTransaction> batch) {
                  stopRequested.set(true);
                }
              },
              Duration.ofMillis(10),
              stopRequested);

      requestPump.runUntilStopped(reqCoord, "runtime-streaming");

      assertThat(windowOpens.get()).isEqualTo(2);
      List<Object> emittedIds =
          sink.batches.stream().flatMap(List::stream).map(e -> e.primaryKey().get("id")).toList();
      assertThat(emittedIds).containsExactly(99L, 1L);
    }
  }

  @Test
  void processPendingRequestsFlushesConsumedLogEventsBeforeRethrowingCoreRequestExecutionException() {
    FakeRuntime runtime = new FakeRuntime(List.of());
    RecordingSink sink = new RecordingSink();
    RecordingObserver observer = new RecordingObserver();
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            observer,
            NoopTap.INSTANCE);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump, observer, Duration.ofSeconds(1), new AtomicBoolean(false));

    ChangeEvent consumedLiveEvent =
        ChangeEventTestFixtures.fromRowMaps(
            new TableId("source", "appdb", "widgets"),
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", 77L),
            null,
            Map.of("id", 77L),
            new ComparablePosition(1),
            "tx-77",
            null);
    Instant commitTimestamp = Instant.parse("2026-03-25T16:00:00Z");
    io.github.aandreakis.dblog.core.request.CoreRequestExecutionException expectedFailure =
        new io.github.aandreakis.dblog.core.request.CoreRequestExecutionException(
            "Timed out waiting for high watermark",
            List.of(consumedLiveEvent),
            commitTimestamp);
    DumpRequestCoordinator<TestTransaction> failingCoordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            throw expectedFailure;
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return 1;
          }
        };

    assertThatThrownBy(
            () -> requestPump.processPendingRequests(failingCoordinator, Duration.ofMillis(5)))
        .isSameAs(expectedFailure);

    assertThat(sink.batches).hasSize(1);
    assertThat(sink.batches.getFirst()).containsExactly(consumedLiveEvent);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedPropagatesHardContractBreachInsteadOfRetryingForever() {
    FakeRuntime runtime = new FakeRuntime(List.of());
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
                observer,
                NoopTap.INSTANCE),
            observer,
            Duration.ofMillis(1),
            Duration.ofSeconds(5),
            stopRequested,
            NoopTap.INSTANCE);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(streamingPump, observer, Duration.ofSeconds(1), stopRequested);

    ChangeEvent consumedLiveEvent =
        ChangeEventTestFixtures.fromRowMaps(
            new TableId("source", "appdb", "widgets"),
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", 88L),
            null,
            Map.of("id", 88L),
            new ComparablePosition(1),
            "tx-88",
            null);
    java.sql.SQLException permissionDenied =
        new java.sql.SQLException("permission denied for relation widgets", "42501");
    io.github.aandreakis.dblog.core.request.CoreRequestExecutionException hardFailure =
        new io.github.aandreakis.dblog.core.request.CoreRequestExecutionException(
            "PostgreSQL failed during dump window coordination",
            permissionDenied,
            List.of(consumedLiveEvent),
            Instant.parse("2026-03-25T16:00:00Z"));
    java.util.concurrent.atomic.AtomicInteger coordinateCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    DumpRequestCoordinator<TestTransaction> failingCoordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            if (coordinateCalls.incrementAndGet() >= 5) {
              stopRequested.set(true);
            }
            throw hardFailure;
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return 1;
          }
        };

    assertThatThrownBy(() -> requestPump.runUntilStopped(failingCoordinator, "runtime-streaming"))
        .isSameAs(hardFailure);
    assertThat(coordinateCalls.get()).isEqualTo(1);
    assertThat(sink.batches).hasSize(1);
    assertThat(sink.batches.getFirst()).containsExactly(consumedLiveEvent);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedRetriesTransientSqlAvailabilityFailureWrappedInCoreRequestExecutionException()
      throws Exception {
    FakeRuntime runtime = new FakeRuntime(List.of());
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
                observer,
                NoopTap.INSTANCE),
            observer,
            Duration.ofMillis(1),
            Duration.ofSeconds(5),
            stopRequested,
            NoopTap.INSTANCE);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(streamingPump, observer, Duration.ofSeconds(1), stopRequested);

    ScheduledRequestBatch<TestTransaction> batch = repairBatch("req-transient", 1);
    java.util.concurrent.atomic.AtomicInteger coordinateCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    DumpRequestCoordinator<TestTransaction> transientThenSuccessCoordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            int attempt = coordinateCalls.incrementAndGet();
            if (attempt == 1) {
              throw new io.github.aandreakis.dblog.core.request.CoreRequestExecutionException(
                  "PostgreSQL source restarted",
                  new java.sql.SQLException(
                      "FATAL: terminating connection due to administrator command", "57P01"));
            }
            stopRequested.set(true);
            return Optional.of(batch);
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> acked) {}

          @Override
          public int pendingRequestCount() {
            return coordinateCalls.get() < 2 ? 1 : 0;
          }
        };

    requestPump.runUntilStopped(transientThenSuccessCoordinator, "runtime-streaming");

    assertThat(coordinateCalls.get()).isEqualTo(2);
    assertThat(sink.batches).hasSize(1);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedPersistsFinalCheckpointToRealH2StateStoreWhenInterrupted() throws Exception {
    try (io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore stateStore =
        new io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore(
            tempDir.resolve("interrupt-h2-state"))) {
      TestTransaction tx = transaction("tx-interrupt", 1, 1);
      Deque<TestTransaction> queue = new ArrayDeque<>(List.of(tx));
      SourceRuntime<TestTransaction> h2BackedRuntime =
          new SourceRuntime<>() {
            @Override
            public Optional<TestTransaction> readPendingTransaction() {
              TestTransaction next = queue.pollFirst();
              if (next == null) {
                Thread.currentThread().interrupt();
              }
              return Optional.ofNullable(next);
            }

            @Override
            public void acknowledge(TestTransaction transaction) {
              stateStore.streamPositions().saveCheckpoint("source-pg", transaction.checkpointPosition());
            }
          };
      RecordingSink sink = new RecordingSink();
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              h2BackedRuntime,
              sink,
              new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
              RuntimeLoopObserver.noop(),
              NoopTap.INSTANCE);
      RuntimeRequestPump<TestTransaction> requestPump =
          new RuntimeRequestPump<>(
              streamingPump,
              RuntimeLoopObserver.noop(),
              Duration.ofSeconds(1),
              new AtomicBoolean(false));

      try {
        requestPump.runUntilStopped(new FakeCoordinator(List.of()), "runtime-streaming");
        assertThat(Thread.interrupted())
            .as("interrupt flag must be restored after shutdown forceFlush")
            .isTrue();
      } finally {
        Thread.interrupted();
      }

      assertThat(stateStore.streamPositions().loadCheckpoint("source-pg"))
          .map(SourcePosition::displayValue)
          .contains("checkpoint:1");
    }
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

  private static ChangeEvent watermarkEvent(TableId tableId, String token, int ord) {
    return new ChangeEvent(
        io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.tableIdFor(
            tableId.databaseName()),
        OperationType.WATERMARK,
        CaptureOrigin.LOG,
        io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.singletonPrimaryKey(),
        null,
        io.github.aandreakis.dblog.core.model.ImmutableRowImage.of(
            Map.of(
                io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.TOKEN_COLUMN, token)),
        new ComparablePosition(ord),
        "tx-wm-" + ord,
        null);
  }

  private static ChangeEvent logUpdateEvent(TableId tableId, int id, int ord) {
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.UPDATE,
        CaptureOrigin.LOG,
        Map.of("id", id),
        Map.of("id", id),
        Map.of("id", id),
        new ComparablePosition(ord),
        "tx-upd-" + ord,
        null);
  }

  private static ChangeEvent logInsertEvent(TableId tableId, int id, int ord) {
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        Map.of("id", id),
        null,
        Map.of("id", id),
        new ComparablePosition(ord),
        "tx-ins-" + ord,
        null);
  }

  private static io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<TestTransaction>
      windowRuntime(
          io.github.aandreakis.dblog.core.schema.TableSchema schema,
          Optional<io.github.aandreakis.dblog.core.reconcile.Chunk> chunk,
          Optional<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple> upperBound,
          io.github.aandreakis.dblog.core.reconcile.WatermarkWindow window,
          Deque<TestTransaction> queue,
          List<TestTransaction> acknowledged) {
    return new io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime<>() {
      @Override
      public String currentRunId() {
        return "run-test";
      }

      @Override
      public <T> T executeChunkRead(
          TableId table,
          io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
          io.github.aandreakis.dblog.adapter.api.ChunkReadWork<T> work) {
        @SuppressWarnings("unchecked")
        T bound = (T) upperBound;
        return bound;
      }

      @Override
      public <T> io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<T>
          executeChunkReadInWatermarkWindow(
              TableId table,
              io.github.aandreakis.dblog.adapter.api.SourceChunkReader reader,
              io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork<T> work) {
        @SuppressWarnings("unchecked")
        T value = (T) chunk;
        return new io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult<>(value, window);
      }

      @Override
      public Optional<TestTransaction> readPendingTransaction() {
        return Optional.ofNullable(queue.pollFirst());
      }

      @Override
      public void acknowledge(TestTransaction transaction) {
        acknowledged.add(transaction);
      }
    };
  }

  private static io.github.aandreakis.dblog.adapter.api.SourceChunkReader staticChunkReader(
      Optional<io.github.aandreakis.dblog.core.reconcile.Chunk> chunk,
      Optional<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple> upperBound) {
    return new io.github.aandreakis.dblog.adapter.api.SourceChunkReader() {
      @Override
      public Optional<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple>
          tableScanUpperBoundPrimaryKeyTuple(
              java.sql.Connection connection, io.github.aandreakis.dblog.core.schema.TableSchema s) {
        return upperBound;
      }

      @Override
      public Optional<io.github.aandreakis.dblog.core.reconcile.Chunk> nextTableChunk(
          java.sql.Connection connection,
          String jobId,
          io.github.aandreakis.dblog.core.schema.TableSchema s,
          io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple startAfterPrimaryKey,
          io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple stopAtPrimaryKey,
          int chunkSize) {
        return chunk;
      }

      @Override
      public Optional<io.github.aandreakis.dblog.core.reconcile.Chunk> targetedPrimaryKeyTuples(
          java.sql.Connection connection,
          String jobId,
          io.github.aandreakis.dblog.core.schema.TableSchema s,
          List<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple> requestedPrimaryKeys) {
        return chunk;
      }
    };
  }
}
