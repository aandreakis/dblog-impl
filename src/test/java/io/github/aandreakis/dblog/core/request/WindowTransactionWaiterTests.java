package io.github.aandreakis.dblog.core.request;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWork;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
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
import io.github.aandreakis.dblog.core.reconcile.WindowReconciler;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class WindowTransactionWaiterTests {
  private static final TableId TABLE = new TableId("source", "appdb", "widgets");
  private static final TableSchema SCHEMA =
      TableSchema.create(
          TABLE,
          List.of(
              new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
              new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
          Instant.parse("2026-04-10T00:00:00Z"));

  @Test
  void reconcileUntilHighStreamsPreHighTransactionsImmediatelyAndReturnsOnlySelectRowsAtHigh() {
    Chunk chunk =
        Chunk.fromMapRows(
            "req-1",
            TABLE.displayName(),
            SCHEMA,
            null,
            List.of(Map.of("id", "1", "name", "old-1"), Map.of("id", "2", "name", "old-2")),
            "2",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-1"), new WatermarkToken("hw-1"));
    TestTx txLw = new TestTx("tx-lw", 1, List.of(watermark("lw-1")));
    TestTx txMid1 = new TestTx("tx-mid-1", 2, List.of(logUpdate("1", "new-1", 2)));
    TestTx txMid2 = new TestTx("tx-mid-2", 3, List.of(logInsert("9", "new-9", 3)));
    TestTx txHw = new TestTx("tx-hw", 4, List.of(watermark("hw-1")));

    QueueRuntime runtime = new QueueRuntime(List.of(txLw, txMid1, txMid2, txHw));
    AtomicLong clock = new AtomicLong(1_000_000L);
    WindowTransactionWaiter<TestTx> waiter =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            runtime,
            Duration.ofMillis(50),
            Duration.ofMillis(200),
            Duration.ofMillis(5),
            clock::get,
            clock::addAndGet);

    WindowReconciler.ReconciliationSession session =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");
    List<String> streamedBatches = new ArrayList<>();

    WindowTransactionWaiter.ReconciledWindow<TestTx> reconciled =
        waiter.reconcileUntilHigh(
            "req-1",
            TABLE,
            "run-1",
            session,
            (reqId, tableId, tx, events) ->
                streamedBatches.add(
                    reqId
                        + ":"
                        + tableId.tableName()
                        + ":"
                        + tx.transactionId()
                        + ":"
                        + events.size()));

    assertThat(streamedBatches)
        .containsExactly("req-1:widgets:tx-mid-1:1", "req-1:widgets:tx-mid-2:1");
    assertThat(reconciled.checkpointTransaction()).isEqualTo(txHw);
    assertThat(reconciled.finalBatchEvents())
        .extracting(e -> e.captureOrigin() + ":" + e.primaryKey().get("id"))
        .containsExactly("SELECT:2");
    assertThat(session.emittedEvents()).isEmpty();
  }

  @Test
  void idleTimeoutDistinguishesLowWatermarkNotSeenVsSeenAndLeavesConsumedEmptyWhenStreaming() {
    Chunk chunk =
        Chunk.fromMapRows(
            "req-idle",
            TABLE.displayName(),
            SCHEMA,
            null,
            List.of(Map.of("id", "1", "name", "old-1")),
            "1",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-i"), new WatermarkToken("hw-i"));

    // Case 1: idle stall before LOW arrives.
    AtomicLong clock1 = new AtomicLong(1_000_000L);
    WindowTransactionWaiter<TestTx> waiter1 =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            new QueueRuntime(List.of()),
            Duration.ofMillis(30),
            Duration.ofMillis(120),
            Duration.ofMillis(10),
            clock1::get,
            clock1::addAndGet);
    WindowReconciler.ReconciliationSession session1 =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");

    assertThatThrownBy(
            () ->
                waiter1.reconcileUntilHigh(
                    "req-idle", TABLE, "run-1", session1, (reqId, t, tx, ev) -> {}))
        .isInstanceOf(WindowWaitTimeoutException.class)
        .satisfies(
            ex -> {
              WindowWaitTimeoutException timeout = (WindowWaitTimeoutException) ex;
              assertThat(timeout.kind())
                  .isEqualTo(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT);
              assertThat(timeout.configuredLimit()).isEqualTo(Duration.ofMillis(30));
              assertThat(timeout.transactionsObserved()).isEqualTo(0L);
              assertThat(timeout.lowWatermarkReceived()).isFalse();
              assertThat(timeout.consumedLogEvents()).isEmpty();
            });

    // Case 2: LOW + one LOG tx arrive (streamed), then idle stall before HIGH.
    AtomicLong clock2 = new AtomicLong(5_000_000L);
    TestTx txLw = new TestTx("tx-lw", 1, List.of(watermark("lw-i")));
    TestTx txLog = new TestTx("tx-log", 2, List.of(logInsert("99", "live", 2)));
    List<ChangeEvent> streamed = new ArrayList<>();
    WindowTransactionWaiter<TestTx> waiter2 =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            new QueueRuntime(List.of(txLw, txLog)),
            Duration.ofMillis(30),
            Duration.ofMillis(120),
            Duration.ofMillis(10),
            clock2::get,
            clock2::addAndGet);
    WindowReconciler.ReconciliationSession session2 =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");

    assertThatThrownBy(
            () ->
                waiter2.reconcileUntilHigh(
                    "req-idle", TABLE, "run-1", session2, (reqId, t, tx, ev) -> streamed.addAll(ev)))
        .isInstanceOf(WindowWaitTimeoutException.class)
        .satisfies(
            ex -> {
              WindowWaitTimeoutException timeout = (WindowWaitTimeoutException) ex;
              assertThat(timeout.kind())
                  .isEqualTo(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT);
              assertThat(timeout.transactionsObserved()).isEqualTo(2L);
              assertThat(timeout.lowWatermarkReceived()).isTrue();
              assertThat(timeout.consumedLogEvents()).isEmpty();
            });
    assertThat(streamed).hasSize(1);
  }

  @Test
  void maxWindowDurationEnforcesEffectiveDeadlineUnderContinuousTrafficAndPartialIdleTail() {
    Chunk chunk =
        Chunk.fromMapRows(
            "req-max",
            TABLE.displayName(),
            SCHEMA,
            null,
            List.of(Map.of("id", "1", "name", "old-1")),
            "1",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-m"), new WatermarkToken("hw-m"));

    // Endless traffic advancing clock by 15ms per tx with idle=30ms, maxWindow=50ms ->
    // exceeds maxWindowDuration even though idleWaitTimeout is never hit!
    AtomicLong clock = new AtomicLong(10_000_000L);
    int[] counter = {0};
    List<ChangeEvent> streamed = new ArrayList<>();
    SupplierRuntime continuousRuntime =
        new SupplierRuntime(
            () -> {
              int n = ++counter[0];
              clock.addAndGet(Duration.ofMillis(15).toNanos());
              if (n == 1) {
                return Optional.of(new TestTx("tx-lw", n, List.of(watermark("lw-m"))));
              }
              return Optional.of(
                  new TestTx("tx-n-" + n, n, List.of(logInsert(Integer.toString(100 + n), "n", n))));
            });

    WindowTransactionWaiter<TestTx> waiter =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            continuousRuntime,
            Duration.ofMillis(30),
            Duration.ofMillis(50),
            Duration.ofMillis(5),
            clock::get,
            clock::addAndGet);
    WindowReconciler.ReconciliationSession session =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");

    assertThatThrownBy(
            () ->
                waiter.reconcileUntilHigh(
                    "req-max", TABLE, "run-1", session, (reqId, t, tx, ev) -> streamed.addAll(ev)))
        .isInstanceOf(WindowWaitTimeoutException.class)
        .hasMessageContaining("maxWindowDuration=PT0.05S")
        .satisfies(
            ex -> {
              WindowWaitTimeoutException timeout = (WindowWaitTimeoutException) ex;
              assertThat(timeout.kind())
                  .isEqualTo(WindowWaitTimeoutException.TimeoutKind.MAX_WINDOW_DURATION_EXCEEDED);
              assertThat(timeout.configuredLimit()).isEqualTo(Duration.ofMillis(50));
              assertThat(timeout.lowWatermarkReceived()).isTrue();
              // Poll-before-ceiling runs one final poll after t=70ms to check for a queued HIGH
              // watermark, observes non-HIGH tx-5, flushes it, and then terminates on the ceiling.
              assertThat(timeout.transactionsObserved()).isEqualTo(5L);
              assertThat(timeout.consumedLogEvents()).isEmpty();
            });
    assertThat(streamed).hasSize(4);

    // Partial tail: tx1 arrives at +35ms (idle=30ms, maxWindow=50ms -> remaining window is 15ms < 30ms),
    // then stream goes idle -> must fire MAX_WINDOW_DURATION_EXCEEDED at +50ms (NOT +65ms)!
    AtomicLong tailClock = new AtomicLong(20_000_000L);
    int[] tailCounter = {0};
    SupplierRuntime tailRuntime =
        new SupplierRuntime(
            () -> {
              if (++tailCounter[0] == 1) {
                tailClock.addAndGet(Duration.ofMillis(35).toNanos());
                return Optional.of(new TestTx("tx-noise", 1, List.of(logInsert("77", "noise", 1))));
              }
              return Optional.empty();
            });
    WindowTransactionWaiter<TestTx> tailWaiter =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            tailRuntime,
            Duration.ofMillis(30),
            Duration.ofMillis(50),
            Duration.ofMillis(5),
            tailClock::get,
            tailClock::addAndGet);
    WindowReconciler.ReconciliationSession tailSession =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");

    assertThatThrownBy(
            () ->
                tailWaiter.reconcileUntilHigh(
                    "req-tail", TABLE, "run-1", tailSession, (reqId, t, tx, ev) -> {}))
        .isInstanceOf(WindowWaitTimeoutException.class)
        .satisfies(
            ex -> {
              WindowWaitTimeoutException timeout = (WindowWaitTimeoutException) ex;
              assertThat(timeout.kind())
                  .isEqualTo(WindowWaitTimeoutException.TimeoutKind.MAX_WINDOW_DURATION_EXCEEDED);
              assertThat(timeout.lowWatermarkReceived()).isFalse();
              assertThat(timeout.elapsed()).isEqualTo(Duration.ofMillis(50));
            });
  }

  @Test
  void rejectsMaxWindowDurationSmallerThanTransactionWaitTimeout() {
    assertThatThrownBy(
            () ->
                new WindowTransactionWaiter<>(
                    "PostgreSQL",
                    "transaction",
                    "dump window",
                    new QueueRuntime(List.of()),
                    Duration.ofSeconds(30),
                    Duration.ofSeconds(10),
                    Duration.ofMillis(5)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("maxWindowDuration");
  }

  @Test
  void reconcileUntilHighSkipsEmptyTransactionsAndReturnsCombinedHighTransactionEvents() {
    Chunk chunk =
        Chunk.fromMapRows(
            "req-combined",
            TABLE.displayName(),
            SCHEMA,
            null,
            List.of(Map.of("id", "1", "name", "old-1"), Map.of("id", "2", "name", "old-2")),
            "2",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-c"), new WatermarkToken("hw-c"));
    TestTx txEmpty = new TestTx("tx-empty", 1, List.of());
    TestTx txLwOnly = new TestTx("tx-lw", 2, List.of(watermark("lw-c")));
    TestTx txCombinedHigh =
        new TestTx(
            "tx-combined-hw",
            3,
            List.of(logUpdate("1", "new-1", 3), watermark("hw-c"), logInsert("77", "post-hw", 4)));

    QueueRuntime runtime = new QueueRuntime(List.of(txEmpty, txLwOnly, txCombinedHigh));
    AtomicLong clock = new AtomicLong(1_000_000L);
    WindowTransactionWaiter<TestTx> waiter =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            runtime,
            Duration.ofMillis(50),
            Duration.ofMillis(200),
            Duration.ofMillis(5),
            clock::get,
            clock::addAndGet);

    WindowReconciler.ReconciliationSession session =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");
    List<String> consumerCalls = new ArrayList<>();

    WindowTransactionWaiter.ReconciledWindow<TestTx> reconciled =
        waiter.reconcileUntilHigh(
            "req-combined",
            TABLE,
            "run-1",
            session,
            (reqId, tableId, tx, events) -> consumerCalls.add(tx.transactionId()));

    assertThat(consumerCalls).isEmpty();
    assertThat(reconciled.checkpointTransaction()).isEqualTo(txCombinedHigh);
    assertThat(reconciled.finalBatchEvents())
        .extracting(e -> e.captureOrigin() + ":" + e.operationType() + ":" + e.primaryKey().get("id"))
        .containsExactly("LOG:UPDATE:1", "SELECT:UPDATE:2", "LOG:INSERT:77");
    assertThat(session.emittedEvents()).isEmpty();
  }

  @Test
  void reconcileUntilHighThrowsWatermarkSequenceExceptionMidTransactionWithoutFlushingPartialEvents() {
    Chunk chunk =
        Chunk.fromMapRows(
            "req-seq-err",
            TABLE.displayName(),
            SCHEMA,
            null,
            List.of(Map.of("id", "1", "name", "old-1")),
            "1",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-s"), new WatermarkToken("hw-s"));
    // Valid LOG event followed by HIGH before LOW in the same transaction.
    TestTx txBad =
        new TestTx("tx-bad", 1, List.of(logInsert("9", "pre-bad", 1), watermark("hw-s")));

    QueueRuntime runtime = new QueueRuntime(List.of(txBad));
    AtomicLong clock = new AtomicLong(1_000_000L);
    WindowTransactionWaiter<TestTx> waiter =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            runtime,
            Duration.ofMillis(50),
            Duration.ofMillis(200),
            Duration.ofMillis(5),
            clock::get,
            clock::addAndGet);
    WindowReconciler.ReconciliationSession session =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");
    List<ChangeEvent> flushed = new ArrayList<>();

    assertThatThrownBy(
            () ->
                waiter.reconcileUntilHigh(
                    "req-seq-err",
                    TABLE,
                    "run-1",
                    session,
                    (reqId, tableId, tx, events) -> flushed.addAll(events)))
        .isInstanceOf(io.github.aandreakis.dblog.core.reconcile.WatermarkSequenceException.class)
        .hasMessageContaining("high watermark arrived before the low watermark");
    assertThat(flushed).isEmpty();
  }

  @Test
  void reconcileUntilHighPropagatesConsumerExceptionUnwrapped() {
    Chunk chunk =
        Chunk.fromMapRows(
            "req-sink-err",
            TABLE.displayName(),
            SCHEMA,
            null,
            List.of(Map.of("id", "1", "name", "old-1")),
            "1",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-e"), new WatermarkToken("hw-e"));
    TestTx txLw = new TestTx("tx-lw", 1, List.of(watermark("lw-e")));
    TestTx txMid = new TestTx("tx-mid", 2, List.of(logInsert("9", "boom", 2)));
    QueueRuntime runtime = new QueueRuntime(List.of(txLw, txMid));
    AtomicLong clock = new AtomicLong(1_000_000L);
    WindowTransactionWaiter<TestTx> waiter =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            runtime,
            Duration.ofMillis(50),
            Duration.ofMillis(200),
            Duration.ofMillis(5),
            clock::get,
            clock::addAndGet);
    WindowReconciler.ReconciliationSession session =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");
    io.github.aandreakis.dblog.sink.jdbc.TargetApplyOperationException sinkBoom =
        new io.github.aandreakis.dblog.sink.jdbc.TargetApplyOperationException(
            new io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailure(
                io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailureType.TARGET_OPERATION_FAILED,
                TABLE,
                TABLE,
                null,
                List.of("id"),
                List.of("id"),
                null,
                null,
                null,
                null,
                "foreign key violation",
                "dump parent table first"),
            "FK violation 23503",
            new java.sql.SQLException("insert or update violates foreign key", "23503"));

    assertThatThrownBy(
            () ->
                waiter.reconcileUntilHigh(
                    "req-sink-err",
                    TABLE,
                    "run-1",
                    session,
                    (reqId, tableId, tx, events) -> {
                      throw sinkBoom;
                    }))
        .isSameAs(sinkBoom);
  }

  @Test
  void reconcileUntilHighHandlesHugeMaxWindowDurationNearLongMaxValueWithoutSignedOverflow() {
    for (Duration hugeMax : List.of(Duration.ofDays(365), Duration.ofDays(200_000))) {
      Chunk chunk =
          Chunk.fromMapRows(
              "req-huge",
              TABLE.displayName(),
              SCHEMA,
              null,
              List.of(Map.of("id", "1", "name", "old-1")),
              "1",
              true);
      WatermarkWindow window =
          new WatermarkWindow(new WatermarkToken("lw-h"), new WatermarkToken("hw-h"));

      // Case 1: normal completion right across the Long.MAX_VALUE nanoClock wrap boundary.
      AtomicLong clockWrap = new AtomicLong(Long.MAX_VALUE - 50_000L);
      QueueRuntime okRuntime =
          new QueueRuntime(
              List.of(
                  new TestTx("tx-lw", 1, List.of(watermark("lw-h"))),
                  new TestTx("tx-log", 2, List.of(logInsert("9", "v", 2))),
                  new TestTx("tx-hw", 3, List.of(watermark("hw-h")))));
      WindowTransactionWaiter<TestTx> okWaiter =
          new WindowTransactionWaiter<>(
              "PostgreSQL",
              "transaction",
              "dump window",
              okRuntime,
              Duration.ofMillis(30),
              hugeMax,
              Duration.ofMillis(5),
              clockWrap::get,
              clockWrap::addAndGet);
      WindowReconciler.ReconciliationSession okSession =
          new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");
      List<ChangeEvent> streamed = new ArrayList<>();

      WindowTransactionWaiter.ReconciledWindow<TestTx> reconciled =
          okWaiter.reconcileUntilHigh(
              "req-huge",
              TABLE,
              "run-1",
              okSession,
              (reqId, tableId, tx, events) -> streamed.addAll(events));
      assertThat(streamed).hasSize(1);
      assertThat(reconciled.finalBatchEvents()).hasSize(1);

      // Case 2: idle stall across Long.MAX_VALUE must fire IDLE_TRANSACTION_TIMEOUT, never a
      // spurious MAX_WINDOW_DURATION_EXCEEDED from signed wraparound.
      AtomicLong idleClock = new AtomicLong(Long.MAX_VALUE - 50_000L);
      WindowTransactionWaiter<TestTx> idleWaiter =
          new WindowTransactionWaiter<>(
              "PostgreSQL",
              "transaction",
              "dump window",
              new QueueRuntime(List.of()),
              Duration.ofMillis(30),
              hugeMax,
              Duration.ofMillis(10),
              idleClock::get,
              idleClock::addAndGet);
      WindowReconciler.ReconciliationSession idleSession =
          new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");

      assertThatThrownBy(
              () ->
                  idleWaiter.reconcileUntilHigh(
                      "req-huge", TABLE, "run-1", idleSession, (reqId, t, tx, ev) -> {}))
          .isInstanceOf(WindowWaitTimeoutException.class)
          .satisfies(
              ex -> {
                WindowWaitTimeoutException timeout = (WindowWaitTimeoutException) ex;
                assertThat(timeout.kind())
                    .isEqualTo(WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT);
                assertThat(timeout.configuredLimit()).isEqualTo(Duration.ofMillis(30));
                assertThat(timeout.elapsed()).isEqualTo(Duration.ofMillis(30));
              });
    }
  }

  @Test
  void pollsAtLeastOnceBeforeEvaluatingWindowCeilingSoQueuedHighWatermarkIsNotDiscarded() {
    Chunk chunk =
        Chunk.fromMapRows(
            "req-poll-first",
            TABLE.displayName(),
            SCHEMA,
            null,
            List.of(Map.of("id", "1", "name", "old-1")),
            "1",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-p"), new WatermarkToken("hw-p"));
    TestTx txLw = new TestTx("tx-lw", 1, List.of(watermark("lw-p")));
    TestTx txHw = new TestTx("tx-hw", 2, List.of(watermark("hw-p")));

    // Clock jumps past maxWindowDuration (50ms) right after tx-lw returns (simulating a GC pause)
    // while tx-hw is already queued in the runtime.
    AtomicLong clock = new AtomicLong(1_000_000L);
    int[] pollCount = {0};
    SupplierRuntime runtime =
        new SupplierRuntime(
            () -> {
              int n = ++pollCount[0];
              if (n == 1) {
                return Optional.of(txLw);
              }
              if (n == 2) {
                return Optional.of(txHw);
              }
              return Optional.empty();
            });

    // Advance clock past maxWindowDuration on the 2nd clock read (when entering 2nd awaitNextTransaction).
    int[] clockReads = {0};
    WindowTransactionWaiter<TestTx> waiter =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            runtime,
            Duration.ofMillis(30),
            Duration.ofMillis(50),
            Duration.ofMillis(5),
            () -> {
              int read = ++clockReads[0];
              if (read >= 3) {
                // Jump +500ms past the 50ms window ceiling before the second wait polls.
                return 1_000_000L + Duration.ofMillis(500).toNanos();
              }
              return clock.get();
            },
            clock::addAndGet);
    WindowReconciler.ReconciliationSession session =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");

    WindowTransactionWaiter.ReconciledWindow<TestTx> reconciled =
        waiter.reconcileUntilHigh("req-poll-first", TABLE, "run-1", session, (r, t, tx, ev) -> {});

    assertThat(reconciled.checkpointTransaction()).isEqualTo(txHw);
    assertThat(pollCount[0]).isEqualTo(2);
    assertThat(reconciled.finalBatchEvents()).hasSize(1);
  }

  @Test
  void excludesLogConsumerBackpressureDurationFromMaxWindowDurationCeiling() {
    Chunk chunk =
        Chunk.fromMapRows(
            "req-slow-sink",
            TABLE.displayName(),
            SCHEMA,
            null,
            List.of(Map.of("id", "1", "name", "old-1")),
            "1",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-s"), new WatermarkToken("hw-s"));
    TestTx txLw = new TestTx("tx-lw", 1, List.of(watermark("lw-s")));
    TestTx txLog1 = new TestTx("tx-log-1", 2, List.of(logInsert("10", "a", 2)));
    TestTx txLog2 = new TestTx("tx-log-2", 3, List.of(logInsert("11", "b", 3)));
    TestTx txHw = new TestTx("tx-hw", 4, List.of(watermark("hw-s")));

    AtomicLong clock = new AtomicLong(1_000_000L);
    QueueRuntime runtime = new QueueRuntime(List.of(txLw, txLog1, txLog2, txHw));
    WindowTransactionWaiter<TestTx> waiter =
        new WindowTransactionWaiter<>(
            "PostgreSQL",
            "transaction",
            "dump window",
            runtime,
            Duration.ofMillis(30),
            Duration.ofMillis(50),
            Duration.ofMillis(5),
            clock::get,
            clock::addAndGet);
    WindowReconciler.ReconciliationSession session =
        new WindowReconciler(NoopTap.INSTANCE).openSession(chunk, window, "run-1");
    List<String> flushedTxIds = new ArrayList<>();

    // Each logConsumer invocation simulates 200ms of slow sink/tap backpressure (4x maxWindowDuration).
    WindowTransactionWaiter.ReconciledWindow<TestTx> reconciled =
        waiter.reconcileUntilHigh(
            "req-slow-sink",
            TABLE,
            "run-1",
            session,
            (reqId, tableId, tx, events) -> {
              clock.addAndGet(Duration.ofMillis(200).toNanos());
              flushedTxIds.add(tx.transactionId());
            });

    assertThat(flushedTxIds).containsExactly("tx-log-1", "tx-log-2");
    assertThat(reconciled.checkpointTransaction()).isEqualTo(txHw);
    assertThat(reconciled.finalBatchEvents()).hasSize(1);
  }

  private static ChangeEvent watermark(String token) {
    return new ChangeEvent(
        WatermarkMetadata.tableIdFor(TABLE.databaseName()),
        OperationType.WATERMARK,
        CaptureOrigin.LOG,
        WatermarkMetadata.singletonPrimaryKey(),
        null,
        ImmutableRowImage.of(Map.of(WatermarkMetadata.TOKEN_COLUMN, token)),
        new OpaqueSourcePosition("wm:" + token),
        null,
        null);
  }

  private static ChangeEvent logUpdate(String id, String name, int ord) {
    return new ChangeEvent(
        TABLE,
        OperationType.UPDATE,
        CaptureOrigin.LOG,
        ImmutableRowImage.of(Map.of("id", id)),
        null,
        ImmutableRowImage.of(Map.of("id", id, "name", name)),
        new OpaqueSourcePosition("lsn:" + ord),
        "tx-" + ord,
        null);
  }

  private static ChangeEvent logInsert(String id, String name, int ord) {
    return new ChangeEvent(
        TABLE,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        ImmutableRowImage.of(Map.of("id", id)),
        null,
        ImmutableRowImage.of(Map.of("id", id, "name", name)),
        new OpaqueSourcePosition("lsn:" + ord),
        "tx-" + ord,
        null);
  }

  private record TestTx(String transactionId, int ordinal, List<ChangeEvent> events)
      implements SourceTransaction<SourcePosition> {
    @Override
    public SourcePosition checkpointPosition() {
      return new OpaqueSourcePosition("lsn:" + ordinal);
    }

    @Override
    public Instant commitTimestamp() {
      return Instant.parse("2026-04-10T00:00:00Z");
    }
  }

  private static final class QueueRuntime implements WatermarkWindowRuntime<TestTx> {
    private final Deque<TestTx> queue;

    private QueueRuntime(List<TestTx> transactions) {
      this.queue = new ArrayDeque<>(transactions);
    }

    @Override
    public String currentRunId() {
      return "run-1";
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
    public Optional<TestTx> readPendingTransaction() {
      return Optional.ofNullable(queue.pollFirst());
    }

    @Override
    public void acknowledge(TestTx transaction) {}
  }

  private static final class SupplierRuntime implements WatermarkWindowRuntime<TestTx> {
    private final Supplier<Optional<TestTx>> supplier;

    private SupplierRuntime(Supplier<Optional<TestTx>> supplier) {
      this.supplier = supplier;
    }

    @Override
    public String currentRunId() {
      return "run-1";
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
    public Optional<TestTx> readPendingTransaction() {
      return supplier.get();
    }

    @Override
    public void acknowledge(TestTx transaction) {}
  }
}
