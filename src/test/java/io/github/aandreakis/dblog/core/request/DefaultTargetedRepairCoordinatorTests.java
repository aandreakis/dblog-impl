package io.github.aandreakis.dblog.core.request;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWork;
import io.github.aandreakis.dblog.adapter.api.ConnectionBoundChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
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
import io.github.aandreakis.dblog.core.reconcile.WatermarkSequenceException;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.reconcile.WindowReconciler;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.SchemaDriftException;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class DefaultTargetedRepairCoordinatorTests {
  @Test
  void deduplicatesRequestedPrimaryKeysPreservingFirstSeenOrder() throws Exception {
    // Per docs/IMPLEMENTATION.md §6.3 targeted-repair chunk selection canonicalises every
    // requested key and deduplicates while preserving first-seen order. A caller that
    // submits a key twice should see it appear once in the missing-key report and the chunk
    // reader should see it only once in its input list.
    TableSchema schema = schema();
    // Duplicate "1" and "2" interleaved with a unique "3"; canonical order should be 1, 2, 3.
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-dedupe",
            DumpScope.PRIMARY_KEYS,
            schema.tableId(),
            schema,
            List.of("1", "2", "1", "3", "2"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1", "name", "a")), // only one key actually present
            "1",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-dedupe"), new WatermarkToken("hw-dedupe"));
    TestTransaction transaction =
        new TestTransaction(
            "tx-dedupe",
            new ComparablePosition(1),
            List.of(
                watermark(schema.tableId(), "lw-dedupe"),
                watermark(schema.tableId(), "hw-dedupe")));
    RecordingChunkReader chunkReader = new RecordingChunkReader(Optional.of(chunk));
    ExecutingFakeRuntime runtime = new ExecutingFakeRuntime(window, List.of(transaction));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "MySQL",
            "transaction",
            runtime,
            chunkReader,
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    TargetedRepairResult<TestTransaction> result = coordinator.coordinate(request, schema);

    // Missing keys only contain each requested key once, in request order.
    assertThat(result.missingPrimaryKeys()).containsExactly("2", "3");
    // The chunk reader receives the canonical deduplicated list.
    assertThat(chunkReader.lastRequestedPrimaryKeyTuples).hasSize(3);
    assertThat(chunkReader.lastRequestedPrimaryKeyTuples.stream().map(t -> t.literal()).toList())
        .containsExactly("1", "2", "3");
  }

  @Test
  void trustsSourceMatchedRequestedKeysWhenCollationChangesReturnedLiteral() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("source", "appdb", "collated_widgets"),
            List.of(
                new ColumnDefinition(
                    "id", "varchar(32)", NeutralColumnType.STRING, true, false),
                new ColumnDefinition(
                    "name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-07-21T00:00:00Z"));
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-collated",
            DumpScope.PRIMARY_KEYS,
            schema.tableId(),
            schema,
            List.of("A"));
    var requestedKey = request.primaryKeyTuples().getFirst();
    var actualKey = schema.primaryKeyTupleFromLiteral("a");
    Chunk chunk =
        new Chunk(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(ImmutableRowImage.of(Map.of("id", "a", "name", "first"))),
            null,
            actualKey,
            true,
            List.of(requestedKey));
    WatermarkWindow window =
        new WatermarkWindow(
            new WatermarkToken("lw-collated"), new WatermarkToken("hw-collated"));
    TestTransaction transaction =
        new TestTransaction(
            "tx-collated",
            new ComparablePosition(1),
            List.of(
                watermark(schema.tableId(), "lw-collated"),
                watermark(schema.tableId(), "hw-collated")));
    RecordingChunkReader chunkReader = new RecordingChunkReader(Optional.of(chunk));
    ExecutingFakeRuntime runtime = new ExecutingFakeRuntime(window, List.of(transaction));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "MySQL",
            "transaction",
            runtime,
            chunkReader,
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    TargetedRepairResult<TestTransaction> result = coordinator.coordinate(request, schema);

    assertThat(result.missingPrimaryKeys()).isEmpty();
    TargetedRepairBatch<TestTransaction> batch =
        (TargetedRepairBatch<TestTransaction>) result.outcome().orElseThrow();
    assertThat(batch.chunk().rows()).extracting(row -> row.get("id")).containsExactly("a");
  }

  @Test
  void failsClosedWhenTargetedRepairReadReturnsSelectedColumnSchemaDrift() throws Exception {
    TableSchema schema = schema();
    TableSchema driftedSchema =
        TableSchema.create(
            schema.tableId(),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "boolean", NeutralColumnType.BOOLEAN, false, true)),
            Instant.parse("2026-04-10T00:05:00Z"));
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-drift", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("1"));
    Chunk driftedChunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            driftedSchema,
            null,
            List.of(Map.of("id", "1", "name", true)),
            "1",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-drift"), new WatermarkToken("hw-drift"));
    RecordingChunkReader chunkReader = new RecordingChunkReader(Optional.of(driftedChunk));
    ExecutingFakeRuntime runtime = new ExecutingFakeRuntime(window, List.of());
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "MySQL",
            "transaction",
            runtime,
            chunkReader,
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    assertThatThrownBy(() -> coordinator.coordinate(request, schema))
        .isInstanceOf(SchemaDriftException.class)
        .hasMessageContaining("selected-column contract changed")
        .hasMessageContaining("full dump required");
  }

  @Test
  void reportsAllRequestedKeysAsMissingWhenNoRowsAreFound() throws Exception {
    // When `targetedPrimaryKeyTuples` returns empty, the coordinator must:
    //   1. return a result with no batch,
    //   2. list every (canonicalised) requested key as missing,
    //   3. still drain the log until the matching high watermark arrives, so the runtime
    //      checkpoint does not stall on the coordinator's own watermark pair.
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-all-missing",
            DumpScope.PRIMARY_KEYS,
            schema.tableId(),
            schema,
            List.of("100", "200", "300"));
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-miss"), new WatermarkToken("hw-miss"));
    // The drain path reconciles through LW and HW; both must appear in the streamed transactions
    // so the reconciler's strict state machine completes.
    TestTransaction lwTransaction =
        new TestTransaction(
            "tx-lw", new ComparablePosition(41), List.of(watermark(schema.tableId(), "lw-miss")));
    TestTransaction hwTransaction =
        new TestTransaction(
            "tx-hw", new ComparablePosition(42), List.of(watermark(schema.tableId(), "hw-miss")));
    RecordingChunkReader chunkReader = new RecordingChunkReader(Optional.empty());
    ExecutingFakeRuntime runtime =
        new ExecutingFakeRuntime(window, List.of(lwTransaction, hwTransaction));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "MySQL",
            "transaction",
            runtime,
            chunkReader,
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    TargetedRepairResult<TestTransaction> result = coordinator.coordinate(request, schema);

    // Empty SELECT still opens LW/HW; the coordinator drains the window through the reconciler
    // and returns a drain outcome so the caller can advance the source checkpoint. The drain
    // outcome carries zero emitted events here (no log traffic in this test's queue).
    TargetedRepairDrainBatch<TestTransaction> drain =
        (TargetedRepairDrainBatch<TestTransaction>) result.outcome().orElseThrow();
    assertThat(drain.emittedEvents()).isEmpty();
    assertThat(drain.missingPrimaryKeys()).containsExactly("100", "200", "300");
    assertThat(result.missingPrimaryKeys()).containsExactly("100", "200", "300");
    // Verify the coordinator drained through the HW transaction; the stub should have no
    // more transactions available.
    assertThat(runtime.remainingTransactions()).isZero();
  }

  @Test
  void emptyChunkDrainMustNotSilentlyEatLiveTransactions() throws Exception {
    // Bug repro, targeted-repair variant. When the watermark-scoped targeted-key read returns
    // an empty chunk, the coordinator opens LW/HW and then "drains to HW" by repeatedly calling
    // readPendingTransaction() and discarding everything that is not the matching HW token.
    // readPendingTransaction() is destructive, so an ordinary LOG transaction that committed
    // between LW and HW is popped and dropped without reaching the sink.
    //
    // Scenario:
    //   - Targeted repair for keys ["100","200","300"], none currently present in the table.
    //   - The queue contains [tx-live (insert of an unrelated row), tx-hw (the matching HW)].
    //   - Contract: tx-live must either be surfaced inside a returned batch, or left in the
    //     queue for the streaming pump to pick up next. Today the drain silently eats it.
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-empty-live",
            DumpScope.PRIMARY_KEYS,
            schema.tableId(),
            schema,
            List.of("100", "200", "300"));
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-live"), new WatermarkToken("hw-live"));
    TestTransaction lwTransaction =
        new TestTransaction(
            "tx-lw",
            new ComparablePosition(40),
            List.of(watermark(schema.tableId(), "lw-live")));
    TestTransaction liveTransaction =
        new TestTransaction(
            "tx-live",
            new ComparablePosition(41),
            List.of(logInsert(schema.tableId(), "99", "late-live-row", 41)));
    TestTransaction hwTransaction =
        new TestTransaction(
            "tx-hw",
            new ComparablePosition(42),
            List.of(watermark(schema.tableId(), "hw-live")));
    RecordingChunkReader chunkReader = new RecordingChunkReader(Optional.empty());
    ExecutingFakeRuntime runtime =
        new ExecutingFakeRuntime(window, List.of(lwTransaction, liveTransaction, hwTransaction));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "MySQL",
            "transaction",
            runtime,
            chunkReader,
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    TargetedRepairResult<TestTransaction> result = coordinator.coordinate(request, schema);

    // Under the fix, the coordinator drives the drain through a reconciler session, so the
    // live transaction's log events arrive as emittedEvents on a drain outcome instead of
    // being silently consumed from the queue.
    TargetedRepairDrainBatch<TestTransaction> drain =
        (TargetedRepairDrainBatch<TestTransaction>) result.outcome().orElseThrow();
    assertThat(drain.emittedEvents())
        .as("live log events must be surfaced through the drain outcome")
        .extracting(e -> String.valueOf(e.primaryKey().get("id")))
        .containsExactly("99");
    assertThat(drain.missingPrimaryKeys()).containsExactly("100", "200", "300");
    assertThat(drain.checkpointTransaction()).isEqualTo(hwTransaction);
    assertThat(runtime.remainingTransactions()).isZero();
  }

  @Test
  void emptyTargetedRepairDrainStillFailsClosedOnUnexpectedWatermarkTokens() throws Exception {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-empty-strict",
            DumpScope.PRIMARY_KEYS,
            schema.tableId(),
            schema,
            List.of("100"));
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-empty-strict"), new WatermarkToken("hw-empty-strict"));
    TestTransaction unexpectedToken =
        new TestTransaction(
            "tx-bad-token",
            new ComparablePosition(41),
            List.of(watermark(schema.tableId(), "unexpected-token")));
    RecordingChunkReader chunkReader = new RecordingChunkReader(Optional.empty());
    ExecutingFakeRuntime runtime =
        new ExecutingFakeRuntime(window, List.of(unexpectedToken));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "MySQL",
            "transaction",
            runtime,
            chunkReader,
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    assertThatThrownBy(() -> coordinator.coordinate(request, schema))
        .isInstanceOf(WatermarkSequenceException.class)
        .hasMessageContaining("unexpected watermark token");
  }

  @Test
  void coordinatesTargetedRepairAndReportsMissingKeys() throws Exception {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-1", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("1", "2"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1", "name", "a")),
            "1",
            true);
    WatermarkWindow window = new WatermarkWindow(new WatermarkToken("lw-1"), new WatermarkToken("hw-1"));
    TestTransaction transaction =
        new TestTransaction(
            "tx-1",
            new ComparablePosition(1),
            List.of(watermark(schema.tableId(), "lw-1"), watermark(schema.tableId(), "hw-1")));
    FakeRuntime runtime =
        new FakeRuntime(Optional.of(chunk), window, List.of(transaction));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "MySQL",
            "transaction",
            runtime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    TargetedRepairResult<TestTransaction> result = coordinator.coordinate(request, schema);
    TargetedRepairBatch<TestTransaction> batch =
        (TargetedRepairBatch<TestTransaction>) result.outcome().orElseThrow();
    coordinator.acknowledge(batch);

    assertThat(result.missingPrimaryKeys()).containsExactly("2");
    assertThat(batch.emittedEvents()).hasSize(1);
    assertThat(runtime.acknowledged).containsExactly(transaction);
  }

  @Test
  void repairKeyChangedBeforeTheLowWatermarkIsNotWrittenBackFromTheRead() throws Exception {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-before-low", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("5"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "5", "name", "stale")),
            "5",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-rb"), new WatermarkToken("hw-rb"));
    TestTransaction beforeLow =
        new TestTransaction(
            "tx-before-low",
            new ComparablePosition(1),
            List.of(logInsert(schema.tableId(), "5", "fresh", 1)));
    TestTransaction lowAndHigh =
        new TestTransaction(
            "tx-watermarks",
            new ComparablePosition(2),
            List.of(watermark(schema.tableId(), "lw-rb"), watermark(schema.tableId(), "hw-rb")));
    FakeRuntime runtime = new FakeRuntime(Optional.of(chunk), window, List.of(beforeLow, lowAndHigh));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    TargetedRepairResult<TestTransaction> result = coordinator.coordinate(request, schema);

    TargetedRepairBatch<TestTransaction> batch =
        (TargetedRepairBatch<TestTransaction>) result.outcome().orElseThrow();
    assertThat(batch.emittedEvents())
        .extracting(event -> event.captureOrigin() + ":" + event.afterRow().get("name"))
        .containsExactly("LOG:fresh");
  }

  @Test
  void runtimeReopenedDuringAnOpenRepairWindowAbortsTheRepairRetryably() throws Exception {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-reopen", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("5"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "5", "name", "selected")),
            "5",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-rr"), new WatermarkToken("hw-rr"));
    TestTransaction replayed =
        new TestTransaction(
            "tx-replayed",
            new ComparablePosition(1),
            List.of(logInsert(schema.tableId(), "6", "replayed", 1)));
    FakeRuntime runtime = new FakeRuntime(Optional.of(chunk), window, List.of(replayed));
    runtime.reopenAtRead = 1;
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    assertThatThrownBy(() -> coordinator.coordinate(request, schema))
        .isInstanceOf(CoreRequestExecutionException.class)
        .hasMessageContaining("runtime reopened during an open window");
    assertThat(runtime.acknowledged).isEmpty();
    // Aborted before reading from the reopened runtime: its first transaction is not discarded.
    assertThat(runtime.remainingTransactions()).isEqualTo(1);
  }

  @Test
  void reconnectOutlastingTheWaitDeadlineStillAbortsTheRepairRetryably() throws Exception {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-slow-reopen", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("5"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "5", "name", "selected")),
            "5",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-rs"), new WatermarkToken("hw-rs"));
    TestTransaction replayed =
        new TestTransaction(
            "tx-replayed",
            new ComparablePosition(1),
            List.of(logInsert(schema.tableId(), "6", "replayed", 1)));
    FakeRuntime runtime = new FakeRuntime(Optional.of(chunk), window, List.of(replayed));
    runtime.reopenAtRead = 1;
    runtime.reopenMillis = 200;
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofMillis(20),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    assertThatThrownBy(() -> coordinator.coordinate(request, schema))
        .as("retryable, not the wait timeout")
        .isInstanceOf(CoreRequestExecutionException.class)
        .hasMessageContaining("runtime reopened during an open window");
    assertThat(runtime.remainingTransactions()).isEqualTo(1);
  }

  @Test
  void runtimeReopenedDuringAnOpenRepairDrainWindowAbortsTheRepairRetryably() throws Exception {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-reopen-drain", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("5"));
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-rd"), new WatermarkToken("hw-rd"));
    TestTransaction replayed =
        new TestTransaction(
            "tx-replayed",
            new ComparablePosition(1),
            List.of(logInsert(schema.tableId(), "6", "replayed", 1)));
    FakeRuntime runtime = new FakeRuntime(Optional.empty(), window, List.of(replayed));
    runtime.reopenAtRead = 1;
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            new RecordingChunkReader(Optional.empty()),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    assertThatThrownBy(() -> coordinator.coordinate(request, schema))
        .isInstanceOf(CoreRequestExecutionException.class)
        .hasMessageContaining("runtime reopened during an open window");
    assertThat(runtime.remainingTransactions()).isEqualTo(1);
  }

  @Test
  void runtimeReopenedOnAnIdleSourceAbortsTheRepairWindowBeforeTheTransactionWaitTimeout() {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-idle-reopen", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("5"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "5", "name", "selected")),
            "5",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-ri"), new WatermarkToken("hw-ri"));
    // An idle source: every poll is empty. The source retry path reopens the runtime on the third
    // poll; no transaction ever arrives that would carry the old run's high watermark.
    FakeRuntime runtime = new FakeRuntime(Optional.of(chunk), window, List.of());
    int[] reads = {0};
    runtime.onRead =
        () -> {
          reads[0]++;
          if (reads[0] == 3) {
            runtime.runId = "run-after-reopen";
          }
        };
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofSeconds(30),
            Duration.ofMillis(5),
            NoopTap.INSTANCE);

    long started = System.nanoTime();
    assertThatThrownBy(() -> coordinator.coordinate(request, schema))
        .isInstanceOf(CoreRequestExecutionException.class)
        .hasMessageContaining("runtime reopened during an open window");
    Duration elapsed = Duration.ofNanos(System.nanoTime() - started);

    assertThat(elapsed)
        .as("the reopen must abort the window on the next empty poll, not at the wait timeout")
        .isLessThan(Duration.ofSeconds(5));
    assertThat(reads[0]).isEqualTo(3);
    assertThat(runtime.acknowledged).isEmpty();
  }

  @Test
  void repairWaitTimeoutThrowsRetryableCoreRequestExecutionExceptionNotIllegalStateException() {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-timeout-retryable", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("5"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "5", "name", "selected")),
            "5",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-rto"), new WatermarkToken("hw-rto"));
    FakeRuntime runtime = new FakeRuntime(Optional.of(chunk), window, List.of());
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofMillis(20),
            Duration.ofMillis(2),
            NoopTap.INSTANCE);

    assertThatThrownBy(() -> coordinator.coordinate(request, schema))
        .isInstanceOf(CoreRequestExecutionException.class)
        .hasMessageContaining("Timed out waiting");
  }

  @Test
  void repairWaitPollsAtLeastOnceEvenWithSubMicrosecondTimeoutWhenWatermarkIsAlreadyQueued() {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-zero-poll", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("5"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "5", "name", "selected")),
            "5",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-rzp"), new WatermarkToken("hw-rzp"));
    TestTransaction ready =
        new TestTransaction(
            "tx-ready",
            new ComparablePosition(1),
            List.of(watermark(schema.tableId(), "lw-rzp"), watermark(schema.tableId(), "hw-rzp")));
    FakeRuntime runtime = new FakeRuntime(Optional.of(chunk), window, List.of(ready));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofNanos(1),
            Duration.ofMillis(1),
            NoopTap.INSTANCE);

    TargetedRepairResult<TestTransaction> result = coordinator.coordinate(request, schema);

    assertThat(result.outcome()).isPresent();
    assertThat(runtime.reads).isEqualTo(1);
  }

  @Test
  void repairWaitExtendsProgressivelyWhileTransactionsArriveAndBoundsMissingHighWatermark() {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-progressive", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("5"));
    Chunk chunk =
        Chunk.fromMapRows(
            request.requestId(),
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "5", "name", "selected")),
            "5",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-rprog"), new WatermarkToken("hw-rprog"));
    TestTransaction tx1 =
        new TestTransaction(
            "tx-1", new ComparablePosition(1), List.of(watermark(schema.tableId(), "lw-rprog")));
    TestTransaction tx2 =
        new TestTransaction(
            "tx-2",
            new ComparablePosition(2),
            List.of(logInsert(schema.tableId(), "99", "in-window", 2)));
    TestTransaction tx3 =
        new TestTransaction(
            "tx-3", new ComparablePosition(3), List.of(watermark(schema.tableId(), "hw-rprog")));

    long[] nowNanos = {1_000_000_000L};
    int[] pollsSinceLastTx = {0};
    Deque<TestTransaction> pending = new ArrayDeque<>(List.of(tx1, tx2, tx3));
    WatermarkWindowRuntime<TestTransaction> progressiveRuntime =
        new WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T value = (T) Optional.of(chunk);
            return value;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            @SuppressWarnings("unchecked")
            T value = (T) Optional.of(chunk);
            return new WatermarkWindowResult<>(value, window);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            pollsSinceLastTx[0]++;
            if (pollsSinceLastTx[0] < 5) {
              return Optional.empty();
            }
            pollsSinceLastTx[0] = 0;
            return Optional.ofNullable(pending.pollFirst());
          }

          @Override
          public void acknowledge(TestTransaction transaction) {}
        };

    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            progressiveRuntime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofMillis(50),
            Duration.ofMillis(10),
            NoopTap.INSTANCE,
            () -> nowNanos[0],
            sleepNanos -> nowNanos[0] += sleepNanos);

    TargetedRepairResult<TestTransaction> result = coordinator.coordinate(request, schema);

    assertThat(Duration.ofNanos(nowNanos[0] - 1_000_000_000L)).isGreaterThan(Duration.ofMillis(100));
    TargetedRepairBatch<TestTransaction> batch =
        (TargetedRepairBatch<TestTransaction>) result.outcome().orElseThrow();
    assertThat(batch.emittedEvents())
        .extracting(e -> e.captureOrigin() + ":" + e.primaryKey().get("id"))
        .containsExactly("LOG:99", "SELECT:5");

    // Now prove bounded overall window wait when HIGH never arrives under endless traffic.
    long[] stuckClock = {2_000_000_000L};
    int[] counter = {0};
    WatermarkWindowRuntime<TestTransaction> stuckRuntime =
        new WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T value = (T) Optional.of(chunk);
            return value;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            @SuppressWarnings("unchecked")
            T value = (T) Optional.of(chunk);
            return new WatermarkWindowResult<>(value, window);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            int ordinal = ++counter[0];
            stuckClock[0] += Duration.ofMillis(20).toNanos();
            if (ordinal == 1) {
              return Optional.of(tx1);
            }
            return Optional.of(
                new TestTransaction(
                    "tx-noise-" + ordinal,
                    new ComparablePosition(ordinal),
                    List.of(logInsert(schema.tableId(), Integer.toString(100 + ordinal), "n", ordinal))));
          }

          @Override
          public void acknowledge(TestTransaction transaction) {}
        };
    DefaultTargetedRepairCoordinator<TestTransaction> stuckCoordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            stuckRuntime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofMillis(50),
            Duration.ofMillis(5),
            NoopTap.INSTANCE,
            () -> stuckClock[0],
            sleepNanos -> stuckClock[0] += sleepNanos);

    assertThatThrownBy(() -> stuckCoordinator.coordinate(request, schema))
        .isInstanceOf(WindowWaitTimeoutException.class)
        .hasMessageContaining("maxWindowDuration")
        .satisfies(
            ex -> {
              WindowWaitTimeoutException timeout = (WindowWaitTimeoutException) ex;
              assertThat(timeout.kind())
                  .isEqualTo(WindowWaitTimeoutException.TimeoutKind.MAX_WINDOW_DURATION_EXCEEDED);
              assertThat(timeout.lowWatermarkReceived()).isTrue();
            });
    assertThat(counter[0]).isLessThanOrEqualTo(30);
  }

  @Test
  void streamingConsumerReceivesPreHighLogTransactionsForRepairAndEmptyDrain() {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "req-repair-stream", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("1", "2"));
    Chunk chunk =
        Chunk.fromMapRows(
            "req-repair-stream",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1", "name", "a"), Map.of("id", "2", "name", "b")),
            "2",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-rs"), new WatermarkToken("hw-rs"));
    TestTransaction txLw =
        new TestTransaction("tx-lw", new ComparablePosition(1), List.of(watermark(schema.tableId(), "lw-rs")));
    TestTransaction txMid =
        new TestTransaction(
            "tx-mid",
            new ComparablePosition(2),
            List.of(logInsert(schema.tableId(), "1", "fresh-1", 2)));
    TestTransaction txHw =
        new TestTransaction("tx-hw", new ComparablePosition(3), List.of(watermark(schema.tableId(), "hw-rs")));

    // Non-empty repair streams pre-HIGH LOG tx and returns only surviving SELECT row at HIGH.
    FakeRuntime runtime = new FakeRuntime(Optional.of(chunk), window, List.of(txLw, txMid, txHw));
    DefaultTargetedRepairCoordinator<TestTransaction> coordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            runtime,
            new FakeChunkReader(chunk),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofMillis(50),
            Duration.ofMillis(200),
            Duration.ofMillis(2),
            NoopTap.INSTANCE);

    List<String> streamedPks = new java.util.ArrayList<>();
    TargetedRepairResult<TestTransaction> result =
        coordinator.coordinate(
            request,
            schema,
            (reqId, tableId, tx, events) ->
                events.forEach(e -> streamedPks.add(String.valueOf(e.primaryKey().get("id")))));

    assertThat(streamedPks).containsExactly("1");
    assertThat(result.outcome()).isPresent();
    assertThat(result.outcome().orElseThrow().emittedEvents())
        .extracting(e -> e.captureOrigin() + ":" + e.primaryKey().get("id"))
        .containsExactly("SELECT:2");

    // 0-row repair drain streams pre-HIGH LOG tx and returns empty drain batch at HIGH.
    FakeRuntime emptyRuntime = new FakeRuntime(Optional.empty(), window, List.of(txLw, txMid, txHw));
    DefaultTargetedRepairCoordinator<TestTransaction> emptyCoordinator =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            emptyRuntime,
            new RecordingChunkReader(Optional.empty()),
            new WindowReconciler(NoopTap.INSTANCE),
            Duration.ofMillis(50),
            Duration.ofMillis(200),
            Duration.ofMillis(2),
            NoopTap.INSTANCE);

    List<String> drainStreamedPks = new java.util.ArrayList<>();
    TargetedRepairResult<TestTransaction> drainResult =
        emptyCoordinator.coordinate(
            request,
            schema,
            (reqId, tableId, tx, events) ->
                events.forEach(e -> drainStreamedPks.add(String.valueOf(e.primaryKey().get("id")))));

    assertThat(drainStreamedPks).containsExactly("1");
    assertThat(drainResult.outcome()).isPresent();
    assertThat(drainResult.outcome().orElseThrow()).isInstanceOf(TargetedRepairDrainBatch.class);
    assertThat(drainResult.outcome().orElseThrow().emittedEvents()).isEmpty();
  }

  private static TableSchema schema() {
    return TableSchema.create(
        new TableId("source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-04-10T00:00:00Z"));
  }

  private static ChangeEvent watermark(TableId tableId, String token) {
    return new ChangeEvent(
        WatermarkMetadata.tableIdFor(tableId.databaseName()),
        OperationType.WATERMARK,
        CaptureOrigin.LOG,
        WatermarkMetadata.singletonPrimaryKey(),
        null,
        ImmutableRowImage.of(Map.of(WatermarkMetadata.TOKEN_COLUMN, token)),
        new OpaqueSourcePosition("wm:" + token),
        null,
        null);
  }

  private static ChangeEvent logInsert(
      TableId tableId, String primaryKey, String name, int ordinal) {
    return new ChangeEvent(
        tableId,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        ImmutableRowImage.of(Map.of("id", primaryKey)),
        null,
        ImmutableRowImage.of(Map.of("id", primaryKey, "name", name)),
        new OpaqueSourcePosition("lsn:" + ordinal),
        "tx-" + ordinal,
        null);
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

  private static final class FakeRuntime implements WatermarkWindowRuntime<TestTransaction> {
    private final Optional<Chunk> windowChunk;
    private final WatermarkWindow window;
    private final Deque<TestTransaction> transactions;
    private final java.util.List<TestTransaction> acknowledged = new java.util.ArrayList<>();
    private String runId = "run-1";
    private Runnable onRead = () -> {};
    private int reads;
    /** The read at which the source retry path reopens the runtime: it returns an empty poll. */
    private int reopenAtRead = -1;
    /** How long that reopening read takes (a slow reconnect). */
    private long reopenMillis;

    private FakeRuntime(Optional<Chunk> windowChunk, WatermarkWindow window, List<TestTransaction> transactions) {
      this.windowChunk = windowChunk;
      this.window = window;
      this.transactions = new ArrayDeque<>(transactions);
    }

    @Override
    public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
      @SuppressWarnings("unchecked")
      T value = (T) windowChunk;
      return value;
    }

    @Override
    public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
        TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
      @SuppressWarnings("unchecked")
      T value = (T) windowChunk;
      return new WatermarkWindowResult<>(value, window);
    }

    @Override
    public Optional<TestTransaction> readPendingTransaction() {
      reads++;
      if (reads == reopenAtRead) {
        // As RetryingWatermarkWindowRuntime: a read that reopens the runtime consumes nothing.
        if (reopenMillis > 0) {
          try {
            Thread.sleep(reopenMillis);
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
          }
        }
        runId = "run-after-reopen";
        return Optional.empty();
      }
      TestTransaction transaction = transactions.pollFirst();
      onRead.run();
      return Optional.ofNullable(transaction);
    }

    @Override
    public void acknowledge(TestTransaction transaction) {
      acknowledged.add(transaction);
    }

    @Override
    public String currentRunId() {
      return runId;
    }

    int remainingTransactions() {
      return transactions.size();
    }
  }

  /**
   * Runtime stub that actually invokes the work lambda passed to
   * {@link WatermarkWindowRuntime#executeChunkReadInWatermarkWindow} so tests that inspect the
   * chunk-reader's received arguments can assert on them.
   */
  private static final class ExecutingFakeRuntime implements WatermarkWindowRuntime<TestTransaction> {
    private final WatermarkWindow window;
    private final Deque<TestTransaction> transactions;

    private ExecutingFakeRuntime(WatermarkWindow window, List<TestTransaction> transactions) {
      this.window = window;
      this.transactions = new ArrayDeque<>(transactions);
    }

    @Override
    public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
      try {
        return work.execute(new ConnectionBoundChunkReader(null, reader));
      } catch (RuntimeException ex) {
        throw ex;
      } catch (Exception ex) {
        throw new RuntimeException(ex);
      }
    }

    @Override
    public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
        TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
      try {
        T value = work.execute(new ConnectionBoundChunkReader(null, reader), window);
        return new WatermarkWindowResult<>(value, window);
      } catch (RuntimeException ex) {
        throw ex;
      } catch (Exception ex) {
        throw new RuntimeException(ex);
      }
    }

    @Override
    public Optional<TestTransaction> readPendingTransaction() {
      return Optional.ofNullable(transactions.pollFirst());
    }

    @Override
    public void acknowledge(TestTransaction transaction) {}

    int remainingTransactions() {
      return transactions.size();
    }
  }

  /**
   * Chunk-reader stub that captures the requested primary-key tuples so tests can assert on
   * what the coordinator actually asked for (e.g. deduplication behaviour).
   */
  private static final class RecordingChunkReader implements SourceChunkReader {
    private final Optional<Chunk> chunk;
    java.util.List<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple>
        lastRequestedPrimaryKeyTuples = java.util.List.of();

    private RecordingChunkReader(Optional<Chunk> chunk) {
      this.chunk = chunk;
    }

    @Override
    public Optional<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple>
        tableScanUpperBoundPrimaryKeyTuple(java.sql.Connection connection, TableSchema schema) {
      return Optional.empty();
    }

    @Override
    public Optional<Chunk> nextTableChunk(
        java.sql.Connection connection,
        String jobId,
        TableSchema schema,
        io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple startAfterPrimaryKey,
        io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple stopAtPrimaryKey,
        int chunkSize) {
      return Optional.empty();
    }

    @Override
    public Optional<Chunk> targetedPrimaryKeyTuples(
        java.sql.Connection connection,
        String jobId,
        TableSchema schema,
        List<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple> requestedPrimaryKeys) {
      this.lastRequestedPrimaryKeyTuples = List.copyOf(requestedPrimaryKeys);
      return chunk;
    }
  }

  private static final class FakeChunkReader implements SourceChunkReader {
    private final Chunk chunk;

    private FakeChunkReader(Chunk chunk) {
      this.chunk = chunk;
    }

    @Override
    public Optional<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple>
        tableScanUpperBoundPrimaryKeyTuple(java.sql.Connection connection, TableSchema schema) {
      return Optional.empty();
    }

    @Override
    public Optional<Chunk> nextTableChunk(
        java.sql.Connection connection,
        String jobId,
        TableSchema schema,
        io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple startAfterPrimaryKey,
        io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple stopAtPrimaryKey,
        int chunkSize) {
      return Optional.empty();
    }

    @Override
    public Optional<Chunk> targetedPrimaryKeyTuples(
        java.sql.Connection connection,
        String jobId,
        TableSchema schema,
        List<io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple> requestedPrimaryKeys) {
      return Optional.of(chunk);
    }
  }
}
