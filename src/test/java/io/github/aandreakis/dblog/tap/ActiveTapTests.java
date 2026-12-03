package io.github.aandreakis.dblog.tap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.aandreakis.dblog.adapter.api.SourceRuntime;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.api.SourceVisibilityPendingException;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWork;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork;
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
import io.github.aandreakis.dblog.core.reconcile.WatermarkSequenceException;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.reconcile.WindowReconciler;
import io.github.aandreakis.dblog.core.request.CoreRequestExecutionException;
import io.github.aandreakis.dblog.core.request.DefaultDumpWindowCoordinator;
import io.github.aandreakis.dblog.core.request.DefaultTargetedRepairCoordinator;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestCoordinator;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.request.DumpWindowOutcome;
import io.github.aandreakis.dblog.core.request.RuntimeStateDumpRequestCoordinator;
import io.github.aandreakis.dblog.core.request.ScheduledRequestBatch;
import io.github.aandreakis.dblog.core.request.TargetedRepairBatch;
import io.github.aandreakis.dblog.core.request.TargetedRepairResult;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.SchemaDriftException;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.runtime.loop.RuntimeRequestPump;
import io.github.aandreakis.dblog.runtime.loop.RuntimeStreamingPump;
import io.github.aandreakis.dblog.runtime.observer.RuntimeLoopObserver;
import io.github.aandreakis.dblog.sink.api.ChangeEventSink;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class ActiveTapTests {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final TableId TABLE = new TableId("db", "public", "orders");
  @TempDir Path tempDir;

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedResetsActiveTapChunkContextAfterAbortedWindowSoStreamingSinkEventHasNullChunkId()
      throws Exception {
    ActiveTap tap = activeTap();
    ChangeEvent inWindowLiveEvent = logInsert("99", "lsn:1", "tx-in-window");
    ChangeEvent subsequentStreamingEvent = logInsert("42", "lsn:2", "tx-stream");
    TestTransaction streamingTx =
        new TestTransaction("tx-stream", new OpaqueSourcePosition("lsn:2"), List.of(subsequentStreamingEvent));
    FakeRuntime runtime = new FakeRuntime(List.of(streamingTx));
    List<ChangeEvent> delivered = new ArrayList<>();
    ChangeEventSink sink = new TappingChangeEventSink(delivered::addAll, "ndjson", tap);
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            RuntimeLoopObserver.noop(),
            tap);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump, RuntimeLoopObserver.noop(), Duration.ofSeconds(1), stopRequested);

    TableSchema schema = schema();
    Chunk chunk =
        Chunk.fromMapRows(
            "req-1",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1")),
            "1",
            true);
    AtomicInteger coordinateCalls = new AtomicInteger();
    DumpRequestCoordinator<TestTransaction> coordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            int call = coordinateCalls.incrementAndGet();
            if (call == 1) {
              tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, new WatermarkToken("lw-abort"));
              tap.onChunkSelected("req-1", chunk);
              throw new CoreRequestExecutionException(
                  "Timed out waiting for high watermark",
                  List.of(inWindowLiveEvent),
                  Instant.parse("2026-03-25T10:00:00Z"));
            }
            if (call == 2) {
              // Request deferred/cancelled: loop falls through to drainOneTransaction.
              return Optional.empty();
            }
            stopRequested.set(true);
            return Optional.empty();
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return coordinateCalls.get() == 0 ? 1 : 0;
          }
        };

    requestPump.runUntilStopped(coordinator, "runtime-streaming");

    List<JsonNode> events = drainTapEvents(tap);
    List<JsonNode> sinkEvents =
        events.stream().filter(n -> "sink.event".equals(n.path("kind").asText())).toList();
    assertThat(sinkEvents).hasSize(2);
    // First sink.event was flushed from inside the aborted window (chunk_id=1).
    assertThat(sinkEvents.get(0).path("pk").asText()).isEqualTo("99");
    assertThat(sinkEvents.get(0).path("chunk_id").asLong()).isEqualTo(1L);
    // Second sink.event came from unrelated streaming after abort: chunk_id MUST be absent/null.
    assertThat(sinkEvents.get(1).path("pk").asText()).isEqualTo("42");
    assertThat(sinkEvents.get(1).hasNonNull("chunk_id"))
        .as("streaming sink.event after aborted window must not have a chunk_id, got %s", sinkEvents.get(1))
        .isFalse();
  }

  @Test
  void processPendingRequestsFlushesPendingTapBufferAndResetsChunkContextOnEmptyAbort()
      throws Exception {
    ActiveTap tap = activeTap();
    ChangeEvent subsequentStreamingEvent = logInsert("55", "lsn:5", "tx-stream-after-abort");
    TestTransaction streamingTx =
        new TestTransaction(
            "tx-stream-after-abort",
            new OpaqueSourcePosition("lsn:5"),
            List.of(subsequentStreamingEvent));
    FakeRuntime runtime = new FakeRuntime(List.of(streamingTx));
    ChangeEventSink sink = new TappingChangeEventSink(events -> {}, "ndjson", tap);
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            RuntimeLoopObserver.noop(),
            tap);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump, RuntimeLoopObserver.noop(), Duration.ofSeconds(1), new AtomicBoolean(false));

    TableSchema schema = schema();
    Chunk chunk =
        Chunk.fromMapRows(
            "req-2",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1")),
            "1",
            true);
    CoreRequestExecutionException timeout =
        new CoreRequestExecutionException("Timed out with zero consumed log events");
    DumpRequestCoordinator<TestTransaction> coordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, new WatermarkToken("lw-empty-abort"));
            tap.onChunkSelected("req-2", chunk);
            throw timeout;
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return 1;
          }
        };

    assertThatThrownBy(() -> requestPump.processPendingRequests(coordinator, Duration.ofMillis(5)))
        .isSameAs(timeout);

    // Buffered watermark.written and chunk.selected from the aborted window were flushed immediately.
    List<JsonNode> preStreamEvents = drainTapEvents(tap);
    assertThat(preStreamEvents)
        .extracting(n -> n.path("kind").asText())
        .contains("watermark.written", "chunk.selected");

    // Subsequent streaming sink.event must carry chunk_id == null.
    streamingPump.drainStreaming("post-abort-stream", Duration.ofMillis(10), Duration.ofMillis(50));
    List<JsonNode> postStreamEvents = drainTapEvents(tap);
    JsonNode streamingSinkEvent =
        postStreamEvents.stream()
            .filter(n -> "sink.event".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    assertThat(streamingSinkEvent.path("pk").asText()).isEqualTo("55");
    assertThat(streamingSinkEvent.hasNonNull("chunk_id"))
        .as(
            "streaming sink.event after processPendingRequests abort must not have a chunk_id, got %s",
            streamingSinkEvent)
        .isFalse();
  }

  @Test
  void emptyChunkDrainAckResetsActiveTapChunkContextSoSubsequentStreamingEventHasNullChunkId()
      throws Exception {
    ActiveTap tap = activeTap();
    TableSchema schema = schema();
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-drain"), new WatermarkToken("hw-drain"));
    TestTransaction wmTx =
        new TestTransaction(
            "tx-wm",
            new OpaqueSourcePosition("lsn:10"),
            List.of(
                new ChangeEvent(
                    WatermarkMetadata.tableIdFor(TABLE.databaseName()),
                    OperationType.WATERMARK,
                    CaptureOrigin.LOG,
                    WatermarkMetadata.singletonPrimaryKey(),
                    null,
                    ImmutableRowImage.of(Map.of(WatermarkMetadata.TOKEN_COLUMN, "lw-drain")),
                    new OpaqueSourcePosition("lsn:10"),
                    "tx-wm",
                    null),
                new ChangeEvent(
                    WatermarkMetadata.tableIdFor(TABLE.databaseName()),
                    OperationType.WATERMARK,
                    CaptureOrigin.LOG,
                    WatermarkMetadata.singletonPrimaryKey(),
                    null,
                    ImmutableRowImage.of(Map.of(WatermarkMetadata.TOKEN_COLUMN, "hw-drain")),
                    new OpaqueSourcePosition("lsn:10"),
                    "tx-wm",
                    null)));
    Deque<TestTransaction> txs = new ArrayDeque<>(List.of(wmTx));
    WatermarkWindowRuntime<TestTransaction> windowRuntime =
        new WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("9"));
            return bound;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, window.low());
            tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, window.high());
            @SuppressWarnings("unchecked")
            T empty = (T) Optional.empty();
            return new WatermarkWindowResult<>(empty, window);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            return Optional.ofNullable(txs.pollFirst());
          }

          @Override
          public void acknowledge(TestTransaction transaction) {}
        };
    SourceChunkReader emptyReader =
        new SourceChunkReader() {
          @Override
          public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(
              Connection connection, TableSchema tableSchema) {
            return Optional.of(tableSchema.primaryKeyTupleFromLiteral("9"));
          }

          @Override
          public Optional<Chunk> nextTableChunk(
              Connection connection,
              String jobId,
              TableSchema tableSchema,
              PrimaryKeyTuple startAfterPrimaryKey,
              PrimaryKeyTuple stopAtPrimaryKey,
              int chunkSize) {
            return Optional.empty();
          }

          @Override
          public Optional<Chunk> targetedPrimaryKeyTuples(
              Connection connection,
              String jobId,
              TableSchema tableSchema,
              List<PrimaryKeyTuple> requestedPrimaryKeys) {
            return Optional.empty();
          }
        };

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("drain-tap"))) {
      DefaultDumpWindowCoordinator<TestTransaction> coordinator =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              emptyReader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      DumpWindowOutcome<TestTransaction> outcome =
          coordinator.coordinateNextTableChunk("job-drain-tap", schema, 10).orElseThrow();
      coordinator.acknowledgeCompletedBatch(outcome);
    }

    drainTapEvents(tap);
    tap.onSinkBatchStart();
    tap.onSinkEvent(logInsert("88", "lsn:11", "tx-after-drain"), "ndjson");
    tap.onSinkBatchCommit();
    List<JsonNode> postDrain = drainTapEvents(tap);
    JsonNode sinkEvent =
        postDrain.stream()
            .filter(n -> "sink.event".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    assertThat(sinkEvent.hasNonNull("chunk_id"))
        .as("streaming sink.event after empty-chunk drain must not have a chunk_id, got %s", sinkEvent)
        .isFalse();
  }

  @Test
  void onSinkBatchCommitEmitsHeartbeatWhenPendingBufferIsEmpty() throws Exception {
    TapConfig config = new TapConfig();
    config.setEnabled(true);
    config.setQueueCapacity(64);
    config.setStandbyThresholdMs(500);
    config.setHeartbeatInterval(Duration.ofNanos(1));
    ActiveTap tap = new ActiveTap(config, "run-empty-hb", "source-empty-hb");

    // Control-only transaction: onCdcBatch drops HEARTBEAT, sink appends nothing, pendingBuffer stays empty.
    ChangeEvent controlHeartbeat =
        new ChangeEvent(
            new TableId("db", "dblog_meta", "heartbeats"),
            OperationType.HEARTBEAT,
            CaptureOrigin.LOG,
            ImmutableRowImage.of(Map.of("id", 1)),
            null,
            ImmutableRowImage.of(Map.of("id", 1)),
            new OpaqueSourcePosition("lsn:hb-1"),
            null,
            null);
    tap.onSinkBatchStart();
    tap.onCdcBatch(List.of(controlHeartbeat));
    tap.onSinkBatchCommit();

    List<JsonNode> events = drainTapEvents(tap);
    assertThat(events)
        .extracting(n -> n.path("kind").asText())
        .containsExactly("stream.heartbeat");
  }

  @Test
  void chunkScopedMethodsDropEventsWhenNoChunkIsActiveInsteadOfEmittingNegativeChunkId()
      throws Exception {
    ActiveTap tap = activeTap();
    TableSchema schema = schema();
    Chunk chunk =
        Chunk.fromMapRows(
            "req-no-chunk",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1")),
            "1",
            true);
    ChangeEvent cause = logInsert("1", "lsn:no-chunk", "tx-no-chunk");

    tap.onSinkBatchStart();
    tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, new WatermarkToken("hw-orphan"));
    tap.onWatermarkReceived(
        Tap.WatermarkLevel.LOW,
        new WatermarkToken("lw-orphan"),
        new OpaqueSourcePosition("lsn:lw-orphan"));
    tap.onChunkSelected("req-no-chunk", chunk);
    tap.onChunkCollision(schema, ImmutableRowImage.of(Map.of("id", "1")), cause);
    tap.onChunkCompleted("req-no-chunk", chunk, List.of(), new OpaqueSourcePosition("lsn:hw-orphan"));
    tap.onSinkBatchCommit();

    List<JsonNode> events = drainTapEvents(tap);
    assertThat(events)
        .as("no chunk-scoped event may be emitted with chunk_id=-1 when no LOW watermark is active")
        .isEmpty();
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void runUntilStoppedFlushesFinalShutdownCheckpointAdvancedToTapQueue() throws Exception {
    ActiveTap tap = activeTap();
    ChangeEvent event = logInsert("77", "lsn:shutdown-1", "tx-shutdown-1");
    TestTransaction tx =
        new TestTransaction("tx-shutdown-1", new OpaqueSourcePosition("lsn:shutdown-1"), List.of(event));
    List<TestTransaction> acknowledged = new ArrayList<>();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    SourceRuntime<TestTransaction> runtime =
        new SourceRuntime<>() {
          private final Deque<TestTransaction> queue = new ArrayDeque<>(List.of(tx));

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
    ChangeEventSink sink = new TappingChangeEventSink(events -> {}, "ndjson", tap);
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            RuntimeLoopObserver.noop(),
            tap);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump, RuntimeLoopObserver.noop(), Duration.ofSeconds(1), stopRequested);
    DumpRequestCoordinator<TestTransaction> idleCoordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            return Optional.empty();
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return 0;
          }
        };

    requestPump.runUntilStopped(idleCoordinator, "runtime-streaming");

    assertThat(acknowledged).containsExactly(tx);
    List<JsonNode> events = drainTapEvents(tap);
    assertThat(events)
        .extracting(n -> n.path("kind").asText())
        .containsExactly("cdc", "sink.event", "checkpoint.advanced");
    JsonNode checkpoint = events.get(2);
    assertThat(checkpoint.path("position").asText()).isEqualTo("lsn:shutdown-1");
    assertThat(checkpoint.path("buffered_events").asLong()).isEqualTo(1L);
    assertThat(checkpoint.path("reason").asText()).isEqualTo("boundary");
    assertThat(checkpoint.path("seq").asLong()).isGreaterThan(events.get(1).path("seq").asLong());
  }

  @Test
  void onCheckpointAdvancedFlushesOutsideSinkBatchAndBuffersInsideSinkBatch() throws Exception {
    ActiveTap tap = activeTap();
    ChangeEvent event = logInsert("12", "lsn:12", "tx-12");

    // Inside an active sink batch, checkpoint.advanced stays buffered until onSinkBatchCommit.
    tap.onSinkBatchStart();
    tap.onCdcBatch(List.of(event));
    tap.onCheckpointAdvanced(new OpaqueSourcePosition("lsn:12"), 1, "batched-threshold");
    assertThat(drainTapEvents(tap)).isEmpty();
    tap.onSinkBatchCommit();
    assertThat(drainTapEvents(tap))
        .extracting(n -> n.path("kind").asText())
        .containsExactly("cdc", "checkpoint.advanced");

    // Outside any sink batch (batched-time, stage-end, shutdown), checkpoint.advanced flushes immediately.
    tap.onCheckpointAdvanced(new OpaqueSourcePosition("lsn:13"), 2, "batched-time");
    tap.onCheckpointAdvanced(new OpaqueSourcePosition("lsn:14"), 3, "stage-end");
    tap.onCheckpointAdvanced(new OpaqueSourcePosition("lsn:15"), 4, "shutdown");
    List<JsonNode> direct = drainTapEvents(tap);
    assertThat(direct)
        .extracting(n -> n.path("kind").asText() + ":" + n.path("reason").asText() + ":" + n.path("position").asText())
        .containsExactly(
            "checkpoint.advanced:time:lsn:13",
            "checkpoint.advanced:boundary:lsn:14",
            "checkpoint.advanced:boundary:lsn:15");
  }

  @Test
  @Timeout(value = 5, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void shutdownForceFlushNeverBlocksWhenTapQueueIsFull() throws Exception {
    TapConfig config = new TapConfig();
    config.setEnabled(true);
    config.setQueueCapacity(16);
    config.setStandbyThresholdMs(500);
    ActiveTap tap = new ActiveTap(config, "run-full-shutdown", "source-full-shutdown");

    TestTransaction tx =
        new TestTransaction(
            "tx-1",
            new OpaqueSourcePosition("lsn:full-1"),
            List.of(logInsert("1", "lsn:full-1", "tx-1")));
    List<TestTransaction> acknowledged = new ArrayList<>();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    SourceRuntime<TestTransaction> runtime =
        new SourceRuntime<>() {
          private final Deque<TestTransaction> queue = new ArrayDeque<>(List.of(tx));

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            TestTransaction next = queue.pollFirst();
            if (next == null) {
              // Fill the tap queue to capacity before requesting stop to simulate a stalled consumer.
              while (tap.queue().depth() < 16) {
                tap.queue().offer("{\"kind\":\"filler\"}\n".getBytes(StandardCharsets.UTF_8));
              }
              stopRequested.set(true);
            }
            return Optional.ofNullable(next);
          }

          @Override
          public void acknowledge(TestTransaction transaction) {
            acknowledged.add(transaction);
          }
        };
    ChangeEventSink sink = new TappingChangeEventSink(events -> {}, "ndjson", tap);
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            sink,
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            RuntimeLoopObserver.noop(),
            tap);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump, RuntimeLoopObserver.noop(), Duration.ofSeconds(1), stopRequested);
    DumpRequestCoordinator<TestTransaction> idleCoordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            return Optional.empty();
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return 0;
          }
        };

    requestPump.runUntilStopped(idleCoordinator, "runtime-streaming");

    assertThat(acknowledged).containsExactly(tx);
  }

  @Test
  void onChunkCompletedOutsideSinkBatchFlushesImmediatelyToTapQueue() throws Exception {
    ActiveTap tap = activeTap();
    TableSchema schema = schema();
    Chunk chunk =
        Chunk.fromMapRows(
            "req-cc-flush",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1")),
            "1",
            false);

    tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, new WatermarkToken("lw-cc-flush"));
    tap.onChunkSelected("req-cc-flush", chunk);
    tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, new WatermarkToken("hw-cc-flush"));
    tap.onWatermarkReceived(
        Tap.WatermarkLevel.LOW,
        new WatermarkToken("lw-cc-flush"),
        new OpaqueSourcePosition("lsn:lw"));
    tap.onWatermarkReceived(
        Tap.WatermarkLevel.HIGH,
        new WatermarkToken("hw-cc-flush"),
        new OpaqueSourcePosition("lsn:hw"));
    tap.onSinkBatchStart();
    tap.onSinkBatchCommit();

    // Non-final chunk completion fires after onSinkBatchCommit with no following batch before idle/shutdown.
    tap.onChunkCompleted("req-cc-flush", chunk, List.of(), new OpaqueSourcePosition("lsn:hw"));

    List<JsonNode> events = drainTapEvents(tap);
    assertThat(events)
        .extracting(n -> n.path("kind").asText())
        .contains("chunk.completed");
  }

  @Test
  void defaultDumpWindowCoordinatorMidWindowFailuresResetChunkContext() throws Exception {
    TableSchema schema = schema();
    TableSchema driftBaseSchema =
        TableSchema.create(
            TABLE,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(64)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-03-25T00:00:00Z"));
    TableSchema driftedSchema =
        TableSchema.create(
            TABLE,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "boolean", NeutralColumnType.BOOLEAN, false, true)),
            Instant.parse("2026-03-25T01:00:00Z"));
    Chunk wmChunk =
        Chunk.fromMapRows(
            "job-wm-err",
            TABLE.displayName(),
            schema,
            null,
            List.of(Map.of("id", "1")),
            "1",
            true);
    Chunk ackChunk =
        Chunk.fromMapRows(
            "job-ack-fail",
            TABLE.displayName(),
            schema,
            null,
            List.of(Map.of("id", "1")),
            "1",
            true);
    Chunk driftedChunk =
        Chunk.fromMapRows(
            "job-drift",
            TABLE.displayName(),
            driftedSchema,
            null,
            List.of(Map.of("id", "1", "name", true)),
            "1",
            true);
    SourceChunkReader dummyReader =
        new SourceChunkReader() {
          @Override
          public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(
              Connection connection, TableSchema tableSchema) {
            return Optional.of(tableSchema.primaryKeyTupleFromLiteral("1"));
          }

          @Override
          public Optional<Chunk> nextTableChunk(
              Connection connection,
              String jobId,
              TableSchema tableSchema,
              PrimaryKeyTuple startAfterPrimaryKey,
              PrimaryKeyTuple stopAtPrimaryKey,
              int chunkSize) {
            return Optional.of(wmChunk);
          }

          @Override
          public Optional<Chunk> targetedPrimaryKeyTuples(
              Connection connection,
              String jobId,
              TableSchema tableSchema,
              List<PrimaryKeyTuple> requestedPrimaryKeys) {
            return Optional.empty();
          }
        };

    // Case 1: WatermarkSequenceException inside open dump window.
    ActiveTap wmTap = activeTap();
    WatermarkWindow wmWindow =
        new WatermarkWindow(new WatermarkToken("lw-wm-err"), new WatermarkToken("hw-wm-err"));
    TestTransaction badTokenTx =
        new TestTransaction(
            "tx-bad",
            new OpaqueSourcePosition("lsn:bad"),
            List.of(watermarkEvent("bogus-token", "lsn:bad", "tx-bad")));
    WatermarkWindowRuntime<TestTransaction> wmRuntime =
        singleWindowRuntime(wmTap, schema, wmWindow, Optional.of(wmChunk), List.of(badTokenTx), null);
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("dump-wm-err"))) {
      DefaultDumpWindowCoordinator<TestTransaction> coordinator =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              wmRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              dummyReader,
              new WindowReconciler(wmTap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              wmTap);
      assertThatThrownBy(() -> coordinator.coordinateNextTableChunk("job-wm-err", schema, 10))
          .isInstanceOf(WatermarkSequenceException.class);
    }
    assertSubsequentStreamingEventHasNullChunkId(wmTap, "WatermarkSequenceException in dump window");

    // Case 2: SchemaDriftException after LOW watermark written.
    ActiveTap driftTap = activeTap();
    WatermarkWindow driftWindow =
        new WatermarkWindow(new WatermarkToken("lw-drift"), new WatermarkToken("hw-drift"));
    WatermarkWindowRuntime<TestTransaction> driftRuntime =
        singleWindowRuntime(
            driftTap, driftBaseSchema, driftWindow, Optional.of(driftedChunk), List.of(), null);
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("dump-drift-err"))) {
      DefaultDumpWindowCoordinator<TestTransaction> coordinator =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              driftRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              dummyReader,
              new WindowReconciler(driftTap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              driftTap);
      assertThatThrownBy(() -> coordinator.coordinateNextTableChunk("job-drift", driftBaseSchema, 10))
          .isInstanceOf(SchemaDriftException.class);
    }
    assertSubsequentStreamingEventHasNullChunkId(driftTap, "SchemaDriftException in dump window");

    // Case 3: SourceVisibilityPendingException thrown after LOW watermark written.
    ActiveTap visTap = activeTap();
    WatermarkWindow visWindow =
        new WatermarkWindow(new WatermarkToken("lw-vis"), new WatermarkToken("hw-vis"));
    WatermarkWindowRuntime<TestTransaction> visRuntime =
        singleWindowRuntime(
            visTap,
            schema,
            visWindow,
            Optional.empty(),
            List.of(),
            new SourceVisibilityPendingException("visibility pending", Map.of()));
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("dump-vis-err"))) {
      DefaultDumpWindowCoordinator<TestTransaction> coordinator =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              visRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              dummyReader,
              new WindowReconciler(visTap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              visTap);
      assertThatThrownBy(() -> coordinator.coordinateNextTableChunk("job-vis", schema, 10))
          .isInstanceOf(SourceVisibilityPendingException.class);
    }
    assertSubsequentStreamingEventHasNullChunkId(
        visTap, "SourceVisibilityPendingException in dump window");

    // Case 4: acknowledgeCompletedBatch failure resets chunk context.
    ActiveTap ackTap = activeTap();
    WatermarkWindow ackWindow =
        new WatermarkWindow(new WatermarkToken("lw-ack-fail"), new WatermarkToken("hw-ack-fail"));
    TestTransaction wmTx =
        new TestTransaction(
            "tx-wm",
            new OpaqueSourcePosition("lsn:ack-fail"),
            List.of(
                watermarkEvent("lw-ack-fail", "lsn:ack-fail-lw", "tx-wm"),
                watermarkEvent("hw-ack-fail", "lsn:ack-fail-hw", "tx-wm")));
    WatermarkWindowRuntime<TestTransaction> ackFailRuntime =
        new WatermarkWindowRuntime<>() {
          private final Deque<TestTransaction> txs = new ArrayDeque<>(List.of(wmTx));

          @Override
          public <T> T executeChunkRead(
              TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("1"));
            return bound;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            ackTap.onWatermarkWritten(Tap.WatermarkLevel.LOW, ackWindow.low());
            ackTap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, ackWindow.high());
            @SuppressWarnings("unchecked")
            T val = (T) Optional.of(ackChunk);
            return new WatermarkWindowResult<>(val, ackWindow);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            return Optional.ofNullable(txs.pollFirst());
          }

          @Override
          public void acknowledge(TestTransaction transaction) {
            throw new IllegalStateException("ack failed");
          }
        };
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("dump-ack-err"))) {
      DefaultDumpWindowCoordinator<TestTransaction> coordinator =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              ackFailRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              dummyReader,
              new WindowReconciler(ackTap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              ackTap);
      DumpWindowOutcome<TestTransaction> outcome =
          coordinator.coordinateNextTableChunk("job-ack-fail", schema, 10).orElseThrow();
      assertThatThrownBy(() -> coordinator.acknowledgeCompletedBatch(outcome))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("ack failed");
    }
    assertSubsequentStreamingEventHasNullChunkId(ackTap, "acknowledgeCompletedBatch failure");
  }

  @Test
  void defaultTargetedRepairCoordinatorEmptyDrainAndMidWindowFailuresResetChunkContext()
      throws Exception {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "repair-tap", DumpScope.PRIMARY_KEYS, TABLE, schema, List.of("999"));
    SourceChunkReader emptyReader =
        new SourceChunkReader() {
          @Override
          public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(
              Connection connection, TableSchema tableSchema) {
            return Optional.empty();
          }

          @Override
          public Optional<Chunk> nextTableChunk(
              Connection connection,
              String jobId,
              TableSchema tableSchema,
              PrimaryKeyTuple startAfterPrimaryKey,
              PrimaryKeyTuple stopAtPrimaryKey,
              int chunkSize) {
            return Optional.empty();
          }

          @Override
          public Optional<Chunk> targetedPrimaryKeyTuples(
              Connection connection,
              String jobId,
              TableSchema tableSchema,
              List<PrimaryKeyTuple> requestedPrimaryKeys) {
            return Optional.empty();
          }
        };

    // Case 1: Empty targeted repair drain resets active chunk context on acknowledge.
    ActiveTap drainTap = activeTap();
    WatermarkWindow drainWindow =
        new WatermarkWindow(new WatermarkToken("lw-rdrain"), new WatermarkToken("hw-rdrain"));
    TestTransaction drainWmTx =
        new TestTransaction(
            "tx-rdrain",
            new OpaqueSourcePosition("lsn:rdrain"),
            List.of(
                watermarkEvent("lw-rdrain", "lsn:rdrain-lw", "tx-rdrain"),
                watermarkEvent("hw-rdrain", "lsn:rdrain-hw", "tx-rdrain")));
    DefaultTargetedRepairCoordinator<TestTransaction> drainCoord =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            singleWindowRuntime(drainTap, schema, drainWindow, Optional.empty(), List.of(drainWmTx), null),
            emptyReader,
            new WindowReconciler(drainTap),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            drainTap);
    TargetedRepairResult<TestTransaction> drainResult = drainCoord.coordinate(request, schema);
    drainCoord.acknowledge(drainResult.outcome().orElseThrow());
    assertSubsequentStreamingEventHasNullChunkId(drainTap, "empty targeted repair drain");

    // Case 2: WatermarkSequenceException in targeted repair resets active chunk context.
    ActiveTap wmTap = activeTap();
    WatermarkWindow wmWindow =
        new WatermarkWindow(new WatermarkToken("lw-rwm"), new WatermarkToken("hw-rwm"));
    TestTransaction badTx =
        new TestTransaction(
            "tx-rbad",
            new OpaqueSourcePosition("lsn:rbad"),
            List.of(watermarkEvent("unexpected-repair-token", "lsn:rbad", "tx-rbad")));
    DefaultTargetedRepairCoordinator<TestTransaction> wmCoord =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            singleWindowRuntime(wmTap, schema, wmWindow, Optional.empty(), List.of(badTx), null),
            emptyReader,
            new WindowReconciler(wmTap),
            Duration.ofSeconds(1),
            Duration.ofMillis(1),
            wmTap);
    assertThatThrownBy(() -> wmCoord.coordinate(request, schema))
        .isInstanceOf(WatermarkSequenceException.class);
    assertSubsequentStreamingEventHasNullChunkId(wmTap, "WatermarkSequenceException in repair");

    // Case 3: Timeout (CoreRequestExecutionException with empty consumed log events) in targeted repair.
    ActiveTap timeoutTap = activeTap();
    WatermarkWindow timeoutWindow =
        new WatermarkWindow(new WatermarkToken("lw-rto"), new WatermarkToken("hw-rto"));
    DefaultTargetedRepairCoordinator<TestTransaction> timeoutCoord =
        new DefaultTargetedRepairCoordinator<>(
            "PostgreSQL",
            "transaction",
            singleWindowRuntime(timeoutTap, schema, timeoutWindow, Optional.empty(), List.of(), null),
            emptyReader,
            new WindowReconciler(timeoutTap),
            Duration.ofMillis(10),
            Duration.ofMillis(1),
            timeoutTap);
    assertThatThrownBy(() -> timeoutCoord.coordinate(request, schema))
        .isInstanceOf(CoreRequestExecutionException.class);
    assertSubsequentStreamingEventHasNullChunkId(timeoutTap, "empty timeout in repair");
  }

  @Test
  void runtimeRequestPumpResetsChunkContextOnNonCoreExceptionAndSinkFailure() throws Exception {
    TableSchema schema = schema();
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "req-pump-err", DumpScope.PRIMARY_KEYS, TABLE, schema, List.of("1"));
    Chunk chunk =
        Chunk.fromMapRows(
            "req-pump-err", TABLE.displayName(), schema, null, List.of(Map.of("id", "1")), "1", true);

    // Case 1: coordinator throws WatermarkSequenceException (not CoreRequestExecutionException).
    ActiveTap tap1 = activeTap();
    RuntimeStreamingPump<TestTransaction> streamingPump1 =
        new RuntimeStreamingPump<>(
            new FakeRuntime(List.of()),
            new TappingChangeEventSink(events -> {}, "ndjson", tap1),
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            RuntimeLoopObserver.noop(),
            tap1);
    RuntimeRequestPump<TestTransaction> requestPump1 =
        new RuntimeRequestPump<>(
            streamingPump1, RuntimeLoopObserver.noop(), Duration.ofSeconds(1), new AtomicBoolean(false));
    DumpRequestCoordinator<TestTransaction> wmFailingCoordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            tap1.onWatermarkWritten(Tap.WatermarkLevel.LOW, new WatermarkToken("lw-pump-wm"));
            throw new WatermarkSequenceException("unexpected watermark token");
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return 1;
          }
        };
    assertThatThrownBy(() -> requestPump1.runUntilStopped(wmFailingCoordinator, "runtime-streaming"))
        .isInstanceOf(WatermarkSequenceException.class);
    assertSubsequentStreamingEventHasNullChunkId(
        tap1, "RuntimeRequestPump non-CoreRequestExecutionException");

    // Case 2: sink failure after coordinateNextBatch opens chunk and returns a batch.
    ActiveTap tap2 = activeTap();
    RuntimeStreamingPump<TestTransaction> streamingPump2 =
        new RuntimeStreamingPump<>(
            new FakeRuntime(List.of()),
            new TappingChangeEventSink(
                events -> {
                  throw new IllegalStateException("sink boom");
                },
                "ndjson",
                tap2),
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            RuntimeLoopObserver.noop(),
            tap2);
    RuntimeRequestPump<TestTransaction> requestPump2 =
        new RuntimeRequestPump<>(
            streamingPump2, RuntimeLoopObserver.noop(), Duration.ofSeconds(1), new AtomicBoolean(false));
    TestTransaction hwTx =
        new TestTransaction(
            "tx-hw", new OpaqueSourcePosition("lsn:hw"), List.of(logInsert("1", "lsn:1", "tx-1")));
    ScheduledRequestBatch<TestTransaction> batch =
        ScheduledRequestBatch.targetedRepair(
            request,
            new TargetedRepairBatch<>(
                request,
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-sink"), new WatermarkToken("hw-sink")),
                List.of(),
                hwTx.events(),
                hwTx));
    DumpRequestCoordinator<TestTransaction> sinkFailCoordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            tap2.onWatermarkWritten(Tap.WatermarkLevel.LOW, new WatermarkToken("lw-sink"));
            tap2.onChunkSelected("req-pump-err", chunk);
            return Optional.of(batch);
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> b) {}

          @Override
          public int pendingRequestCount() {
            return 1;
          }
        };
    assertThatThrownBy(() -> requestPump2.runUntilStopped(sinkFailCoordinator, "runtime-streaming"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("sink boom");
    assertSubsequentStreamingEventHasNullChunkId(tap2, "RuntimeRequestPump sink failure");
  }

  @Test
  void onChunkAbortedWhenNoChunkIsActivePreservesOuterSinkBatchAtomicity() throws Exception {
    ActiveTap tap = activeTap();
    ChangeEvent outerEvent = logInsert("7", "lsn:outer-7", "tx-outer");

    tap.onSinkBatchStart();
    tap.onCdcBatch(List.of(outerEvent));
    tap.onSinkEvent(outerEvent, "ndjson");

    // No chunk is active; onChunkAborted must be a no-op and leave the outer sink batch intact.
    tap.onChunkAborted();
    assertThat(drainTapEvents(tap)).isEmpty();

    tap.onSinkBatchCommit();
    List<JsonNode> events = drainTapEvents(tap);
    assertThat(events)
        .extracting(n -> n.path("kind").asText())
        .containsExactly("cdc", "sink.event");
    assertThat(events.get(0).path("seq").asLong()).isEqualTo(1L);
    assertThat(events.get(1).path("seq").asLong()).isEqualTo(2L);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void liveDumpWindowEmitsInWindowCdcInCausalOrderBeforeCollisionAndHighWatermarkWithoutDuplication()
      throws Exception {
    ActiveTap tap = activeTap();
    TableSchema schema = schema();
    Chunk chunk =
        Chunk.fromMapRows(
            "req-live-dump",
            TABLE.displayName(),
            schema,
            null,
            List.of(Map.of("id", "1"), Map.of("id", "2"), Map.of("id", "3")),
            "3",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-live-1"), new WatermarkToken("hw-live-1"));

    ChangeEvent collidingUpdate = logUpdate("2", "lsn:20", "tx-mid");
    ChangeEvent passthroughInsert = logInsert("99", "lsn:21", "tx-mid");
    ChangeEvent postWindowInsert = logInsert("200", "lsn:40", "tx-post-stream");

    TestTransaction lwTx =
        new TestTransaction(
            "tx-lw",
            new OpaqueSourcePosition("lsn:10"),
            List.of(watermarkEvent("lw-live-1", "lsn:10", "tx-lw")));
    TestTransaction midTx =
        new TestTransaction(
            "tx-mid",
            new OpaqueSourcePosition("lsn:21"),
            List.of(collidingUpdate, passthroughInsert));
    TestTransaction hwTx =
        new TestTransaction(
            "tx-hw",
            new OpaqueSourcePosition("lsn:30"),
            List.of(watermarkEvent("hw-live-1", "lsn:30", "tx-hw")));
    TestTransaction postStreamTx =
        new TestTransaction(
            "tx-post-stream",
            new OpaqueSourcePosition("lsn:40"),
            List.of(postWindowInsert));

    Deque<TestTransaction> queue = new ArrayDeque<>(List.of(lwTx, midTx, hwTx, postStreamTx));
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    WatermarkWindowRuntime<TestTransaction> windowRuntime =
        new WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(
              TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("3"));
            return bound;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, window.low());
            tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, window.high());
            @SuppressWarnings("unchecked")
            T val = (T) Optional.of(chunk);
            return new WatermarkWindowResult<>(val, window);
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
          public void acknowledge(TestTransaction transaction) {}
        };
    SourceChunkReader reader = staticChunkReader(Optional.of(chunk), Optional.of("3"));

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("live-causal-dump"))) {
      stateStore
          .dumpRequests()
          .upsert(new DumpRequest("req-live-dump", DumpScope.TABLE, TABLE, List.of()));
      DefaultDumpWindowCoordinator<TestTransaction> dumpCoord =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              reader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      DefaultTargetedRepairCoordinator<TestTransaction> repairCoord =
          new DefaultTargetedRepairCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              reader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      RuntimeStateDumpRequestCoordinator<TestTransaction> requestCoord =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-test",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              repairCoord,
              () -> List.of(schema),
              10,
              tap);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              windowRuntime,
              new TappingChangeEventSink(events -> {}, "ndjson", tap),
              new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
              RuntimeLoopObserver.noop(),
              tap);
      RuntimeRequestPump<TestTransaction> requestPump =
          new RuntimeRequestPump<>(
              streamingPump, RuntimeLoopObserver.noop(), Duration.ofMillis(10), stopRequested);

      requestPump.runUntilStopped(requestCoord, "runtime-streaming");
    }

    List<JsonNode> events = drainTapEvents(tap);

    // Strictly monotonic contiguous sequence numbers with zero gaps.
    for (int i = 0; i < events.size(); i++) {
      assertThat(events.get(i).path("seq").asLong()).isEqualTo(i + 1L);
    }

    // Zero duplicate cdc events: exactly one cdc for pk=2, pk=99, and pk=200.
    List<JsonNode> cdcEvents =
        events.stream().filter(n -> "cdc".equals(n.path("kind").asText())).toList();
    assertThat(cdcEvents)
        .extracting(n -> n.path("pk").asText())
        .containsExactly("2", "99", "200");

    JsonNode lwRx =
        events.stream()
            .filter(
                n ->
                    "watermark.received".equals(n.path("kind").asText())
                        && "LOW".equals(n.path("level").asText()))
            .findFirst()
            .orElseThrow();
    JsonNode cdcColliding = cdcEvents.get(0);
    JsonNode collision =
        events.stream()
            .filter(n -> "chunk.collision".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    JsonNode cdcPassthrough = cdcEvents.get(1);
    JsonNode hwRx =
        events.stream()
            .filter(
                n ->
                    "watermark.received".equals(n.path("kind").asText())
                        && "HIGH".equals(n.path("level").asText()))
            .findFirst()
            .orElseThrow();
    JsonNode chunkCompleted =
        events.stream()
            .filter(n -> "chunk.completed".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    JsonNode cdcPostStream = cdcEvents.get(2);
    List<JsonNode> sinkEvents =
        events.stream().filter(n -> "sink.event".equals(n.path("kind").asText())).toList();

    // Exact Algorithm 1 causal seq order under per-transaction in-window LOG streaming:
    // lw_rx < cdc(2) < collision(2) < cdc(99) < sink.event(LOG, 2 & 99, chunk_id=1)
    // < hw_rx < sink.event(SELECT, 1 & 3, chunk_id=1) < chunk.completed < post cdc < post sink.event.
    assertThat(lwRx.path("seq").asLong()).isLessThan(cdcColliding.path("seq").asLong());
    assertThat(cdcColliding.path("seq").asLong()).isLessThan(collision.path("seq").asLong());
    assertThat(collision.path("seq").asLong()).isLessThan(cdcPassthrough.path("seq").asLong());
    assertThat(sinkEvents).hasSize(5);
    for (int i = 0; i < 2; i++) {
      assertThat(sinkEvents.get(i).path("origin").asText()).isEqualTo("LOG");
      assertThat(sinkEvents.get(i).path("seq").asLong())
          .isGreaterThan(cdcPassthrough.path("seq").asLong());
      assertThat(sinkEvents.get(i).path("seq").asLong()).isLessThan(hwRx.path("seq").asLong());
      assertThat(sinkEvents.get(i).path("chunk_id").asLong()).isEqualTo(1L);
    }
    for (int i = 2; i < 4; i++) {
      assertThat(sinkEvents.get(i).path("origin").asText()).isEqualTo("SELECT");
      assertThat(sinkEvents.get(i).path("seq").asLong()).isGreaterThan(hwRx.path("seq").asLong());
      assertThat(sinkEvents.get(i).path("seq").asLong())
          .isLessThan(chunkCompleted.path("seq").asLong());
      assertThat(sinkEvents.get(i).path("chunk_id").asLong()).isEqualTo(1L);
    }
    assertThat(chunkCompleted.path("emitted").asLong()).isEqualTo(2L);
    assertThat(chunkCompleted.path("excluded").asLong()).isEqualTo(1L);
    assertThat(chunkCompleted.path("seq").asLong()).isLessThan(cdcPostStream.path("seq").asLong());
    assertThat(cdcPostStream.path("seq").asLong()).isLessThan(sinkEvents.get(4).path("seq").asLong());
    assertThat(sinkEvents.get(4).path("pk").asText()).isEqualTo("200");
    assertThat(sinkEvents.get(4).hasNonNull("chunk_id")).isFalse();

    // Timestamps satisfy Hydroscope's lw_rx <= cdc.ts <= hw_rx invariant.
    Instant lwRxTs = Instant.parse(lwRx.path("ts").asText());
    Instant cdcCollidingTs = Instant.parse(cdcColliding.path("ts").asText());
    Instant collisionTs = Instant.parse(collision.path("ts").asText());
    Instant cdcPassthroughTs = Instant.parse(cdcPassthrough.path("ts").asText());
    Instant hwRxTs = Instant.parse(hwRx.path("ts").asText());
    assertThat(cdcCollidingTs).isAfterOrEqualTo(lwRxTs);
    assertThat(collisionTs).isAfterOrEqualTo(cdcCollidingTs);
    assertThat(cdcPassthroughTs).isAfterOrEqualTo(collisionTs);
    assertThat(hwRxTs).isAfterOrEqualTo(cdcPassthroughTs);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void liveTargetedRepairAndAbortedWindowEmitSingleCausalCdcEvents() throws Exception {
    ActiveTap tap = activeTap();
    TableSchema schema = schema();
    Chunk chunk =
        Chunk.fromMapRows(
            "req-repair-causal",
            TABLE.displayName(),
            schema,
            null,
            List.of(Map.of("id", "10"), Map.of("id", "11")),
            "11",
            true);
    ChangeEvent abortedLiveEvent = logInsert("77", "lsn:abort-1", "tx-abort-1");
    ChangeEvent repairCollision = logUpdate("10", "lsn:rep-2", "tx-rep-2");
    AtomicInteger attempt = new AtomicInteger();
    Deque<TestTransaction> queue = new ArrayDeque<>();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    WatermarkWindowRuntime<TestTransaction> windowRuntime =
        new WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(
              TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.empty();
            return bound;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            int n = attempt.incrementAndGet();
            WatermarkWindow w =
                new WatermarkWindow(new WatermarkToken("lw-r-" + n), new WatermarkToken("hw-r-" + n));
            tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, w.low());
            tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, w.high());
            if (n == 1) {
              // Attempt 1 sees LW + one live CDC, then times out before HW.
              queue.addLast(
                  new TestTransaction(
                      "tx-a1-lw",
                      new OpaqueSourcePosition("lsn:a1-lw"),
                      List.of(watermarkEvent("lw-r-1", "lsn:a1-lw", "tx-a1-lw"))));
              queue.addLast(
                  new TestTransaction(
                      "tx-abort-1",
                      new OpaqueSourcePosition("lsn:abort-1"),
                      List.of(abortedLiveEvent)));
            } else {
              // Attempt 2 completes cleanly with one colliding CDC.
              queue.addLast(
                  new TestTransaction(
                      "tx-a2-lw",
                      new OpaqueSourcePosition("lsn:a2-lw"),
                      List.of(watermarkEvent("lw-r-2", "lsn:a2-lw", "tx-a2-lw"))));
              queue.addLast(
                  new TestTransaction(
                      "tx-rep-2",
                      new OpaqueSourcePosition("lsn:rep-2"),
                      List.of(repairCollision)));
              queue.addLast(
                  new TestTransaction(
                      "tx-a2-hw",
                      new OpaqueSourcePosition("lsn:a2-hw"),
                      List.of(watermarkEvent("hw-r-2", "lsn:a2-hw", "tx-a2-hw"))));
            }
            @SuppressWarnings("unchecked")
            T val = (T) Optional.of(chunk);
            return new WatermarkWindowResult<>(val, w);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            TestTransaction next = queue.pollFirst();
            if (next == null && attempt.get() >= 2) {
              stopRequested.set(true);
            }
            return Optional.ofNullable(next);
          }

          @Override
          public void acknowledge(TestTransaction transaction) {}
        };
    SourceChunkReader reader = staticChunkReader(Optional.of(chunk), Optional.empty());

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("live-causal-repair-abort"))) {
      stateStore
          .dumpRequests()
          .upsert(
              DumpRequest.fromPrimaryKeyLiterals(
                  "req-repair-causal", DumpScope.PRIMARY_KEYS, TABLE, schema, List.of("10", "11")));
      DefaultDumpWindowCoordinator<TestTransaction> dumpCoord =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              reader,
              new WindowReconciler(tap),
              Duration.ofMillis(20),
              Duration.ofMillis(1),
              tap);
      DefaultTargetedRepairCoordinator<TestTransaction> repairCoord =
          new DefaultTargetedRepairCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              reader,
              new WindowReconciler(tap),
              Duration.ofMillis(20),
              Duration.ofMillis(1),
              tap);
      RuntimeStateDumpRequestCoordinator<TestTransaction> requestCoord =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-test",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              repairCoord,
              () -> List.of(schema),
              10,
              tap);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              windowRuntime,
              new TappingChangeEventSink(events -> {}, "ndjson", tap),
              new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
              RuntimeLoopObserver.noop(),
              tap);
      RuntimeRequestPump<TestTransaction> requestPump =
          new RuntimeRequestPump<>(
              streamingPump, RuntimeLoopObserver.noop(), Duration.ofMillis(10), stopRequested);

      requestPump.runUntilStopped(requestCoord, "runtime-streaming");
    }

    List<JsonNode> events = drainTapEvents(tap);
    List<JsonNode> cdcEvents =
        events.stream().filter(n -> "cdc".equals(n.path("kind").asText())).toList();
    // Aborted window pk=77 emitted ONCE (not doubled by handleAbortedRequestWindow),
    // and repair collision pk=10 emitted ONCE before chunk.collision and hw_rx.
    assertThat(cdcEvents).extracting(n -> n.path("pk").asText()).containsExactly("77", "10");

    JsonNode collision =
        events.stream()
            .filter(n -> "chunk.collision".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    JsonNode hwRx =
        events.stream()
            .filter(
                n ->
                    "watermark.received".equals(n.path("kind").asText())
                        && "HIGH".equals(n.path("level").asText()))
            .findFirst()
            .orElseThrow();
    assertThat(cdcEvents.get(1).path("seq").asLong()).isLessThan(collision.path("seq").asLong());
    assertThat(collision.path("seq").asLong()).isLessThan(hwRx.path("seq").asLong());
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void emptyTargetedRepairDrainWithInWindowLiveCdcEmitsCausalSingleCdcAndClearsChunkId()
      throws Exception {
    ActiveTap tap = activeTap();
    TableSchema schema = schema();
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-ed"), new WatermarkToken("hw-ed"));
    ChangeEvent inDrainLive = logInsert("55", "lsn:ed-mid", "tx-ed-mid");
    ChangeEvent postDrainStream = logInsert("56", "lsn:ed-post", "tx-ed-post");
    Deque<TestTransaction> queue =
        new ArrayDeque<>(
            List.of(
                new TestTransaction(
                    "tx-ed-lw",
                    new OpaqueSourcePosition("lsn:ed-lw"),
                    List.of(watermarkEvent("lw-ed", "lsn:ed-lw", "tx-ed-lw"))),
                new TestTransaction(
                    "tx-ed-mid", new OpaqueSourcePosition("lsn:ed-mid"), List.of(inDrainLive)),
                new TestTransaction(
                    "tx-ed-hw",
                    new OpaqueSourcePosition("lsn:ed-hw"),
                    List.of(watermarkEvent("hw-ed", "lsn:ed-hw", "tx-ed-hw"))),
                new TestTransaction(
                    "tx-ed-post",
                    new OpaqueSourcePosition("lsn:ed-post"),
                    List.of(postDrainStream))));
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    WatermarkWindowRuntime<TestTransaction> windowRuntime =
        new WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(
              TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.empty();
            return bound;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, window.low());
            tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, window.high());
            @SuppressWarnings("unchecked")
            T val = (T) Optional.empty();
            return new WatermarkWindowResult<>(val, window);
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
          public void acknowledge(TestTransaction transaction) {}
        };
    SourceChunkReader reader = staticChunkReader(Optional.empty(), Optional.empty());

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("live-empty-drain-causal"))) {
      stateStore
          .dumpRequests()
          .upsert(
              DumpRequest.fromPrimaryKeyLiterals(
                  "req-ed-causal", DumpScope.PRIMARY_KEYS, TABLE, schema, List.of("999")));
      DefaultDumpWindowCoordinator<TestTransaction> dumpCoord =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              reader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      DefaultTargetedRepairCoordinator<TestTransaction> repairCoord =
          new DefaultTargetedRepairCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              reader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      RuntimeStateDumpRequestCoordinator<TestTransaction> requestCoord =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-test",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              repairCoord,
              () -> List.of(schema),
              10,
              tap);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              windowRuntime,
              new TappingChangeEventSink(events -> {}, "ndjson", tap),
              new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
              RuntimeLoopObserver.noop(),
              tap);
      RuntimeRequestPump<TestTransaction> requestPump =
          new RuntimeRequestPump<>(
              streamingPump, RuntimeLoopObserver.noop(), Duration.ofMillis(10), stopRequested);

      requestPump.runUntilStopped(requestCoord, "runtime-streaming");
    }

    List<JsonNode> events = drainTapEvents(tap);
    List<JsonNode> cdcEvents =
        events.stream().filter(n -> "cdc".equals(n.path("kind").asText())).toList();
    assertThat(cdcEvents).extracting(n -> n.path("pk").asText()).containsExactly("55", "56");

    JsonNode lwRx =
        events.stream()
            .filter(
                n ->
                    "watermark.received".equals(n.path("kind").asText())
                        && "LOW".equals(n.path("level").asText()))
            .findFirst()
            .orElseThrow();
    JsonNode hwRx =
        events.stream()
            .filter(
                n ->
                    "watermark.received".equals(n.path("kind").asText())
                        && "HIGH".equals(n.path("level").asText()))
            .findFirst()
            .orElseThrow();
    assertThat(lwRx.path("seq").asLong()).isLessThan(cdcEvents.get(0).path("seq").asLong());
    assertThat(cdcEvents.get(0).path("seq").asLong()).isLessThan(hwRx.path("seq").asLong());

    List<JsonNode> sinkEvents =
        events.stream().filter(n -> "sink.event".equals(n.path("kind").asText())).toList();
    assertThat(sinkEvents).hasSize(2);
    assertThat(sinkEvents.get(0).path("pk").asText()).isEqualTo("55");
    assertThat(sinkEvents.get(0).path("chunk_id").asLong()).isEqualTo(1L);
    assertThat(sinkEvents.get(1).path("pk").asText()).isEqualTo("56");
    assertThat(sinkEvents.get(1).hasNonNull("chunk_id")).isFalse();
  }

  @Test
  @Timeout(value = 3, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void drainStreamingExitsWithoutDeadlockOnFullTapQueueWhenStoppedAndInterrupted()
      throws Exception {
    TapConfig config = new TapConfig();
    config.setEnabled(true);
    config.setQueueCapacity(16);
    config.setStandbyThresholdMs(500);
    ActiveTap tap = new ActiveTap(config, "run-drain-full", "source-drain-full");

    TestTransaction tx =
        new TestTransaction(
            "tx-drain-full",
            new OpaqueSourcePosition("lsn:drain-full-1"),
            List.of(logInsert("1", "lsn:drain-full-1", "tx-drain-full")));
    List<TestTransaction> acknowledged = new ArrayList<>();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicReference<RuntimeRequestPump<TestTransaction>> pumpRef =
        new java.util.concurrent.atomic.AtomicReference<>();
    SourceRuntime<TestTransaction> runtime =
        new SourceRuntime<>() {
          private final Deque<TestTransaction> queue = new ArrayDeque<>(List.of(tx));

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            TestTransaction next = queue.pollFirst();
            if (next == null) {
              while (tap.queue().depth() < 16) {
                tap.queue().offer("{\"kind\":\"filler\"}\n".getBytes(StandardCharsets.UTF_8));
              }
              pumpRef.get().requestStop();
              Thread.currentThread().interrupt();
            }
            return Optional.ofNullable(next);
          }

          @Override
          public void acknowledge(TestTransaction transaction) {
            acknowledged.add(transaction);
          }
        };
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            new TappingChangeEventSink(events -> {}, "ndjson", tap),
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            RuntimeLoopObserver.noop(),
            tap);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump, RuntimeLoopObserver.noop(), Duration.ofSeconds(1), stopRequested);
    pumpRef.set(requestPump);
    // Drive through RuntimeStreamingPump.drainStreaming directly with stop + interrupt set.
    try {
      int drained =
          streamingPump.drainStreaming(
              "request-idle-drain", Duration.ofMillis(50), Duration.ofMillis(50));
      assertThat(drained).isEqualTo(1);
      assertThat(Thread.interrupted())
          .as("interrupt status must be restored after drainStreaming shutdown flush")
          .isTrue();
    } finally {
      Thread.interrupted();
    }
    assertThat(acknowledged).containsExactly(tx);
  }

  @Test
  @Timeout(value = 3, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void processPendingRequestsExitsWithoutDeadlockOnStopDuringIdleDrainWithFullTapQueue()
      throws Exception {
    TapConfig config = new TapConfig();
    config.setEnabled(true);
    config.setQueueCapacity(16);
    config.setStandbyThresholdMs(500);
    ActiveTap tap = new ActiveTap(config, "run-proc-stop", "source-proc-stop");

    TestTransaction tx =
        new TestTransaction(
            "tx-proc-stop",
            new OpaqueSourcePosition("lsn:proc-stop-1"),
            List.of(logInsert("1", "lsn:proc-stop-1", "tx-proc-stop")));
    List<TestTransaction> acknowledged = new ArrayList<>();
    AtomicBoolean stopRequested = new AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicReference<RuntimeRequestPump<TestTransaction>> pumpRef =
        new java.util.concurrent.atomic.AtomicReference<>();
    SourceRuntime<TestTransaction> runtime =
        new SourceRuntime<>() {
          private final Deque<TestTransaction> queue = new ArrayDeque<>(List.of(tx));

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            TestTransaction next = queue.pollFirst();
            if (next == null) {
              while (tap.queue().depth() < 16) {
                tap.queue().offer("{\"kind\":\"filler\"}\n".getBytes(StandardCharsets.UTF_8));
              }
              pumpRef.get().requestStop();
              Thread.currentThread().interrupt();
            }
            return Optional.ofNullable(next);
          }

          @Override
          public void acknowledge(TestTransaction transaction) {
            acknowledged.add(transaction);
          }
        };
    RuntimeStreamingPump<TestTransaction> streamingPump =
        new RuntimeStreamingPump<>(
            runtime,
            new TappingChangeEventSink(events -> {}, "ndjson", tap),
            new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
            RuntimeLoopObserver.noop(),
            tap);
    RuntimeRequestPump<TestTransaction> requestPump =
        new RuntimeRequestPump<>(
            streamingPump, RuntimeLoopObserver.noop(), Duration.ofSeconds(1), stopRequested);
    pumpRef.set(requestPump);
    DumpRequestCoordinator<TestTransaction> deferringCoordinator =
        new DumpRequestCoordinator<>() {
          @Override
          public Optional<ScheduledRequestBatch<TestTransaction>> coordinateNextBatch() {
            return Optional.empty();
          }

          @Override
          public void acknowledgeCompletedBatch(ScheduledRequestBatch<TestTransaction> batch) {}

          @Override
          public int pendingRequestCount() {
            return 1;
          }
        };

    try {
      requestPump.processPendingRequests(deferringCoordinator, Duration.ofMillis(50));
      assertThat(Thread.interrupted())
          .as("interrupt status must be restored when processPendingRequests exits on stop")
          .isTrue();
    } finally {
      Thread.interrupted();
    }
    assertThat(acknowledged).containsExactly(tx);
  }

  @Test
  void onCheckpointAdvancedWithShutdownReasonFlushesBestEffortEvenInsideActiveSinkBatch()
      throws Exception {
    ActiveTap tap = activeTap();
    tap.onSinkBatchStart();
    tap.onCdcBatch(List.of(logInsert("31", "lsn:31", "tx-31")));
    tap.onCheckpointAdvanced(new OpaqueSourcePosition("lsn:31"), 1, "shutdown");

    List<JsonNode> events = drainTapEvents(tap);
    assertThat(events)
        .extracting(n -> n.path("kind").asText())
        .containsExactly("cdc", "checkpoint.advanced");
    assertThat(events.get(1).path("reason").asText()).isEqualTo("boundary");

    // Verify inSinkBatch was cleared so a subsequent outside-batch checkpoint also flushes immediately.
    tap.onCheckpointAdvanced(new OpaqueSourcePosition("lsn:32"), 0, "batched-time");
    assertThat(drainTapEvents(tap))
        .extracting(n -> n.path("kind").asText() + ":" + n.path("position").asText())
        .containsExactly("checkpoint.advanced:lsn:32");
  }

  @Test
  void maybeEmitHeartbeatDroppedOnFullQueueDoesNotCreateSequenceGap() throws Exception {
    TapConfig config = new TapConfig();
    config.setEnabled(true);
    config.setQueueCapacity(16);
    config.setStandbyThresholdMs(500);
    config.setHeartbeatInterval(Duration.ofNanos(1));
    ActiveTap tap = new ActiveTap(config, "run-hb-gap", "source-hb-gap");

    // Emit event #1 normally.
    tap.onSinkBatchStart();
    tap.onCdcBatch(List.of(logInsert("1", "lsn:1", "tx-1")));
    tap.onSinkBatchCommit();
    List<JsonNode> initial = drainTapEvents(tap);
    assertThat(initial.get(0).path("seq").asLong()).isEqualTo(1L);
    long lastSeq = initial.get(initial.size() - 1).path("seq").asLong();

    // Fill the queue completely so maybeEmitHeartbeat()'s offer() returns false.
    while (tap.queue().depth() < 16) {
      tap.queue().offer("{\"kind\":\"filler\"}\n".getBytes(StandardCharsets.UTF_8));
    }
    tap.onSinkBatchStart();
    tap.onSinkBatchCommit(); // empty buffer -> calls maybeEmitHeartbeat(), dropped because queue full

    // Drain fillers so next real event enters cleanly.
    drainTapEvents(tap);

    tap.onSinkBatchStart();
    tap.onCdcBatch(List.of(logInsert("2", "lsn:2", "tx-2")));
    tap.onSinkBatchCommit();
    List<JsonNode> afterDrop = drainTapEvents(tap);
    JsonNode secondCdc =
        afterDrop.stream()
            .filter(n -> "cdc".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    assertThat(secondCdc.path("seq").asLong())
        .as("dropped heartbeat must not leave a seq gap before the next committed event")
        .isEqualTo(lastSeq + 1L);
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void processPendingRequestsEmitsCausalSingleCdcAcrossPreLowCrossTableMultiTxAndEmptyDumpDrain()
      throws Exception {
    ActiveTap tap = activeTap();
    TableSchema ordersSchema = schema();
    TableId otherTable = new TableId("db", "public", "accounts");
    Chunk chunk1 =
        Chunk.fromMapRows(
            "req-multi",
            TABLE.displayName(),
            ordersSchema,
            null,
            List.of(Map.of("id", "1"), Map.of("id", "2"), Map.of("id", "3")),
            "3",
            false);

    // Pre-LW colliding event, cross-table event, and multiple in-window transactions for chunk 1,
    // followed by an empty tail dump drain (DumpWindowDrainBatch) carrying a live in-window CDC.
    ChangeEvent preLwCollision = logUpdate("1", "lsn:5", "tx-pre-lw");
    ChangeEvent crossTableEvent =
        new ChangeEvent(
            otherTable,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            ImmutableRowImage.of(Map.of("id", "2")),
            ImmutableRowImage.of(Map.of("id", "2")),
            ImmutableRowImage.of(Map.of("id", "2")),
            new OpaqueSourcePosition("lsn:12"),
            "tx-cross",
            null);
    ChangeEvent tx2Collision = logUpdate("2", "lsn:15", "tx-mid-2");
    ChangeEvent tx3Passthrough = logInsert("88", "lsn:18", "tx-mid-3");
    ChangeEvent drainLiveInsert = logInsert("91", "lsn:25", "tx-drain-live");

    WatermarkWindow w1 =
        new WatermarkWindow(new WatermarkToken("lw-m1"), new WatermarkToken("hw-m1"));
    WatermarkWindow w2 =
        new WatermarkWindow(new WatermarkToken("lw-m2"), new WatermarkToken("hw-m2"));
    AtomicInteger windowOpens = new AtomicInteger();
    Deque<TestTransaction> queue = new ArrayDeque<>();
    WatermarkWindowRuntime<TestTransaction> windowRuntime =
        new WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(
              TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(ordersSchema.primaryKeyTupleFromLiteral("9"));
            return bound;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            int n = windowOpens.incrementAndGet();
            if (n == 1) {
              tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, w1.low());
              tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, w1.high());
              queue.addLast(
                  new TestTransaction(
                      "tx-pre-lw", new OpaqueSourcePosition("lsn:5"), List.of(preLwCollision)));
              queue.addLast(
                  new TestTransaction(
                      "tx-lw-1",
                      new OpaqueSourcePosition("lsn:10"),
                      List.of(watermarkEvent("lw-m1", "lsn:10", "tx-lw-1"))));
              queue.addLast(
                  new TestTransaction(
                      "tx-cross", new OpaqueSourcePosition("lsn:12"), List.of(crossTableEvent)));
              queue.addLast(
                  new TestTransaction(
                      "tx-mid-2", new OpaqueSourcePosition("lsn:15"), List.of(tx2Collision)));
              queue.addLast(
                  new TestTransaction(
                      "tx-mid-3", new OpaqueSourcePosition("lsn:18"), List.of(tx3Passthrough)));
              queue.addLast(
                  new TestTransaction(
                      "tx-hw-1",
                      new OpaqueSourcePosition("lsn:20"),
                      List.of(watermarkEvent("hw-m1", "lsn:20", "tx-hw-1"))));
              @SuppressWarnings("unchecked")
              T val = (T) Optional.of(chunk1);
              return new WatermarkWindowResult<>(val, w1);
            }
            tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, w2.low());
            tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, w2.high());
            queue.addLast(
                new TestTransaction(
                    "tx-lw-2",
                    new OpaqueSourcePosition("lsn:22"),
                    List.of(watermarkEvent("lw-m2", "lsn:22", "tx-lw-2"))));
            queue.addLast(
                new TestTransaction(
                    "tx-drain-live", new OpaqueSourcePosition("lsn:25"), List.of(drainLiveInsert)));
            queue.addLast(
                new TestTransaction(
                    "tx-hw-2",
                    new OpaqueSourcePosition("lsn:28"),
                    List.of(watermarkEvent("hw-m2", "lsn:28", "tx-hw-2"))));
            @SuppressWarnings("unchecked")
            T val = (T) Optional.empty();
            return new WatermarkWindowResult<>(val, w2);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            return Optional.ofNullable(queue.pollFirst());
          }

          @Override
          public void acknowledge(TestTransaction transaction) {}
        };
    SourceChunkReader reader = staticChunkReader(Optional.of(chunk1), Optional.of("9"));

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("process-pending-causal"))) {
      stateStore
          .dumpRequests()
          .upsert(new DumpRequest("req-multi", DumpScope.TABLE, TABLE, List.of()));
      DefaultDumpWindowCoordinator<TestTransaction> dumpCoord =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              reader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      DefaultTargetedRepairCoordinator<TestTransaction> repairCoord =
          new DefaultTargetedRepairCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              reader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      RuntimeStateDumpRequestCoordinator<TestTransaction> requestCoord =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-test",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              repairCoord,
              () -> List.of(ordersSchema),
              3,
              tap);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              windowRuntime,
              new TappingChangeEventSink(events -> {}, "ndjson", tap),
              new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
              RuntimeLoopObserver.noop(),
              tap);
      RuntimeRequestPump<TestTransaction> requestPump =
          new RuntimeRequestPump<>(
              streamingPump,
              RuntimeLoopObserver.noop(),
              Duration.ofMillis(10),
              new AtomicBoolean(false));

      requestPump.processPendingRequests(requestCoord, Duration.ofMillis(20));
    }

    List<JsonNode> events = drainTapEvents(tap);
    for (int i = 0; i < events.size(); i++) {
      assertThat(events.get(i).path("seq").asLong()).isEqualTo(i + 1L);
    }

    // All 5 LOG events (pre-LW, cross-table, tx2 collision, tx3 passthrough, empty dump drain live)
    // appear ONCE each in exact causal order.
    List<JsonNode> cdcEvents =
        events.stream().filter(n -> "cdc".equals(n.path("kind").asText())).toList();
    assertThat(cdcEvents)
        .extracting(n -> n.path("table").asText() + ":" + n.path("pk").asText())
        .containsExactly(
            "db.public.orders:1",
            "db.public.accounts:2",
            "db.public.orders:2",
            "db.public.orders:88",
            "db.public.orders:91");

    List<JsonNode> collisions =
        events.stream().filter(n -> "chunk.collision".equals(n.path("kind").asText())).toList();
    // Cross-table accounts:2 must NOT collide with orders chunk; only orders:1 and orders:2 collide.
    assertThat(collisions)
        .extracting(n -> n.path("excluded_pk").asText())
        .containsExactly("1", "2");

    List<JsonNode> lwRxs =
        events.stream()
            .filter(
                n ->
                    "watermark.received".equals(n.path("kind").asText())
                        && "LOW".equals(n.path("level").asText()))
            .toList();
    List<JsonNode> hwRxs =
        events.stream()
            .filter(
                n ->
                    "watermark.received".equals(n.path("kind").asText())
                        && "HIGH".equals(n.path("level").asText()))
            .toList();
    assertThat(lwRxs).hasSize(2);
    assertThat(hwRxs).hasSize(2);

    // Pre-LW: cdc(1) < collision(1) < lw_rx(1).
    assertThat(cdcEvents.get(0).path("seq").asLong()).isLessThan(collisions.get(0).path("seq").asLong());
    assertThat(collisions.get(0).path("seq").asLong()).isLessThan(lwRxs.get(0).path("seq").asLong());
    // In-window chunk 1: lw_rx(1) < cdc(accounts:2) < cdc(orders:2) < collision(2) < cdc(orders:88) < hw_rx(1).
    assertThat(lwRxs.get(0).path("seq").asLong()).isLessThan(cdcEvents.get(1).path("seq").asLong());
    assertThat(cdcEvents.get(1).path("seq").asLong()).isLessThan(cdcEvents.get(2).path("seq").asLong());
    assertThat(cdcEvents.get(2).path("seq").asLong()).isLessThan(collisions.get(1).path("seq").asLong());
    assertThat(collisions.get(1).path("seq").asLong()).isLessThan(cdcEvents.get(3).path("seq").asLong());
    assertThat(cdcEvents.get(3).path("seq").asLong()).isLessThan(hwRxs.get(0).path("seq").asLong());
    // Empty dump drain (chunk 2): lw_rx(2) < cdc(orders:91) < hw_rx(2).
    assertThat(lwRxs.get(1).path("seq").asLong()).isLessThan(cdcEvents.get(4).path("seq").asLong());
    assertThat(cdcEvents.get(4).path("seq").asLong()).isLessThan(hwRxs.get(1).path("seq").asLong());

    // Subsequent streaming sink.event has null chunk_id after the empty dump drain completed.
    assertSubsequentStreamingEventHasNullChunkId(tap, "empty DumpWindowDrainBatch in processPendingRequests");
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void sinkFailureAfterRealWindowReconcilerInWindowCdcResetsChunkAndBatchStateCleanly()
      throws Exception {
    ActiveTap tap = activeTap();
    TableSchema schema = schema();
    Chunk chunk =
        Chunk.fromMapRows(
            "req-sink-fail",
            TABLE.displayName(),
            schema,
            null,
            List.of(Map.of("id", "1"), Map.of("id", "2")),
            "2",
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-sf"), new WatermarkToken("hw-sf"));
    Deque<TestTransaction> queue =
        new ArrayDeque<>(
            List.of(
                new TestTransaction(
                    "tx-sf-lw",
                    new OpaqueSourcePosition("lsn:sf-1"),
                    List.of(watermarkEvent("lw-sf", "lsn:sf-1", "tx-sf-lw"))),
                new TestTransaction(
                    "tx-sf-mid",
                    new OpaqueSourcePosition("lsn:sf-2"),
                    List.of(logUpdate("2", "lsn:sf-2", "tx-sf-mid"))),
                new TestTransaction(
                    "tx-sf-hw",
                    new OpaqueSourcePosition("lsn:sf-3"),
                    List.of(watermarkEvent("hw-sf", "lsn:sf-3", "tx-sf-hw")))));
    WatermarkWindowRuntime<TestTransaction> windowRuntime =
        new WatermarkWindowRuntime<>() {
          @Override
          public <T> T executeChunkRead(
              TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
            @SuppressWarnings("unchecked")
            T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("2"));
            return bound;
          }

          @Override
          public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
              TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
            tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, window.low());
            tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, window.high());
            @SuppressWarnings("unchecked")
            T val = (T) Optional.of(chunk);
            return new WatermarkWindowResult<>(val, window);
          }

          @Override
          public Optional<TestTransaction> readPendingTransaction() {
            return Optional.ofNullable(queue.pollFirst());
          }

          @Override
          public void acknowledge(TestTransaction transaction) {}
        };
    SourceChunkReader reader = staticChunkReader(Optional.of(chunk), Optional.of("2"));

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("real-reconciler-sink-fail"))) {
      stateStore
          .dumpRequests()
          .upsert(new DumpRequest("req-sink-fail", DumpScope.TABLE, TABLE, List.of()));
      DefaultDumpWindowCoordinator<TestTransaction> dumpCoord =
          new DefaultDumpWindowCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              stateStore.dumpProgress(),
              stateStore.schemas(),
              reader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      DefaultTargetedRepairCoordinator<TestTransaction> repairCoord =
          new DefaultTargetedRepairCoordinator<>(
              "PostgreSQL",
              "transaction",
              windowRuntime,
              reader,
              new WindowReconciler(tap),
              Duration.ofSeconds(1),
              Duration.ofMillis(1),
              tap);
      RuntimeStateDumpRequestCoordinator<TestTransaction> requestCoord =
          new RuntimeStateDumpRequestCoordinator<>(
              "PostgreSQL",
              "source-test",
              stateStore.dumpRequests(),
              stateStore.schemas(),
              dumpCoord,
              repairCoord,
              () -> List.of(schema),
              10,
              tap);
      RuntimeStreamingPump<TestTransaction> streamingPump =
          new RuntimeStreamingPump<>(
              windowRuntime,
              new TappingChangeEventSink(
                  events -> {
                    throw new IllegalStateException("target sink unavailable");
                  },
                  "ndjson",
                  tap),
              new CheckpointFlushPolicy(100, Duration.ofMinutes(5)),
              RuntimeLoopObserver.noop(),
              tap);
      RuntimeRequestPump<TestTransaction> requestPump =
          new RuntimeRequestPump<>(
              streamingPump,
              RuntimeLoopObserver.noop(),
              Duration.ofMillis(10),
              new AtomicBoolean(false));

      assertThatThrownBy(() -> requestPump.runUntilStopped(requestCoord, "runtime-streaming"))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("target sink unavailable");
    }

    List<JsonNode> failureEvents = drainTapEvents(tap);
    for (int i = 0; i < failureEvents.size(); i++) {
      assertThat(failureEvents.get(i).path("seq").asLong()).isEqualTo(i + 1L);
    }
    long lastFailureSeq = failureEvents.get(failureEvents.size() - 1).path("seq").asLong();

    // Exact failure ordering: in-window cdc precedes error, zero sink.event, zero chunk.completed.
    assertThat(failureEvents)
        .extracting(n -> n.path("kind").asText())
        .doesNotContain("sink.event", "chunk.completed");
    JsonNode inWindowCdc =
        failureEvents.stream()
            .filter(n -> "cdc".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    JsonNode errorEvent =
        failureEvents.stream()
            .filter(n -> "error".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    assertThat(inWindowCdc.path("seq").asLong()).isLessThan(errorEvent.path("seq").asLong());

    // Subsequent streaming batch preserves batch atomicity, contiguous seq, and chunk_id == null.
    ChangeEvent postFailureEvent = logInsert("500", "lsn:sf-post", "tx-sf-post");
    tap.onSinkBatchStart();
    tap.onCdcBatch(List.of(postFailureEvent));
    tap.onSinkEvent(postFailureEvent, "ndjson");
    assertThat(drainTapEvents(tap)).isEmpty();
    tap.onSinkBatchCommit();

    List<JsonNode> postEvents = drainTapEvents(tap);
    assertThat(postEvents)
        .extracting(n -> n.path("kind").asText())
        .containsExactly("cdc", "sink.event");
    assertThat(postEvents.get(0).path("seq").asLong()).isEqualTo(lastFailureSeq + 1L);
    assertThat(postEvents.get(1).path("seq").asLong()).isEqualTo(lastFailureSeq + 2L);
    assertThat(postEvents.get(1).hasNonNull("chunk_id")).isFalse();
  }

  @Test
  void onChunkAbortedEmitsChunkAbortedWireEventAndRemainsNonBlockingWhenQueueFull()
      throws Exception {
    ActiveTap tap = activeTap();
    TableSchema schema = schema();
    Chunk chunk =
        Chunk.fromMapRows(
            "req-abort-evt",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(Map.of("id", "1")),
            "1",
            false);

    tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, new WatermarkToken("lw-abort-evt"));
    tap.onChunkSelected("req-abort-evt", chunk);
    tap.onChunkAborted();

    List<JsonNode> events = drainTapEvents(tap);
    assertThat(events)
        .extracting(n -> n.path("kind").asText())
        .containsExactly("watermark.written", "chunk.selected", "chunk.aborted");
    JsonNode aborted = events.get(2);
    assertThat(aborted.path("chunk_id").asLong()).isEqualTo(1L);
    assertThat(aborted.path("seq").asLong()).isEqualTo(3L);
    assertThat(aborted.path("run_id").asText()).isEqualTo("run-test");
    assertThat(aborted.path("source_id").asText()).isEqualTo("source-test");

    // Calling onChunkAborted again with no active chunk is a no-op.
    tap.onChunkAborted();
    assertThat(drainTapEvents(tap)).isEmpty();

    // When the queue is already full, onChunkAborted must not block or skip sequence numbers.
    TapConfig smallConfig = new TapConfig();
    smallConfig.setEnabled(true);
    smallConfig.setQueueCapacity(16);
    smallConfig.setStandbyThresholdMs(500);
    ActiveTap fullTap = new ActiveTap(smallConfig, "run-full-abort", "src-full-abort");
    for (int i = 0; i < 16; i++) {
      fullTap.onWatermarkWritten(Tap.WatermarkLevel.LOW, new WatermarkToken("lw-fill-" + i));
      fullTap.onSinkBatchCommit();
    }
    // Queue is at capacity 16 with active chunk_id == 16, so abort must return without blocking.
    fullTap.onChunkAborted();
    List<JsonNode> fullEvents = drainTapEvents(fullTap);
    assertThat(fullEvents).hasSize(16);
    long lastSeq = fullEvents.get(15).path("seq").asLong();

    fullTap.onSinkBatchStart();
    fullTap.onSinkEvent(logInsert("77", "lsn:after-full-abort", "tx-after-full"), "ndjson");
    fullTap.onSinkBatchCommit();
    List<JsonNode> afterFull = drainTapEvents(fullTap);
    assertThat(afterFull).hasSize(1);
    assertThat(afterFull.get(0).path("seq").asLong()).isEqualTo(lastSeq + 1L);
    assertThat(afterFull.get(0).hasNonNull("chunk_id")).isFalse();
  }

  private static SourceChunkReader staticChunkReader(
      Optional<Chunk> chunk, Optional<String> upperBound) {
    return new SourceChunkReader() {
      @Override
      public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(
          Connection connection, TableSchema tableSchema) {
        return upperBound.map(tableSchema::primaryKeyTupleFromLiteral);
      }

      @Override
      public Optional<Chunk> nextTableChunk(
          Connection connection,
          String jobId,
          TableSchema tableSchema,
          PrimaryKeyTuple startAfterPrimaryKey,
          PrimaryKeyTuple stopAtPrimaryKey,
          int chunkSize) {
        return chunk;
      }

      @Override
      public Optional<Chunk> targetedPrimaryKeyTuples(
          Connection connection,
          String jobId,
          TableSchema tableSchema,
          List<PrimaryKeyTuple> requestedPrimaryKeys) {
        return chunk;
      }
    };
  }

  private static ChangeEvent logUpdate(String pk, String lsn, String txId) {
    ImmutableRowImage pkImage = ImmutableRowImage.of(Map.of("id", pk));
    return new ChangeEvent(
        TABLE,
        OperationType.UPDATE,
        CaptureOrigin.LOG,
        pkImage,
        pkImage,
        pkImage,
        new OpaqueSourcePosition(lsn),
        txId,
        null);
  }

  private static void assertSubsequentStreamingEventHasNullChunkId(ActiveTap tap, String scenario)
      throws Exception {
    drainTapEvents(tap);
    tap.onSinkBatchStart();
    tap.onSinkEvent(logInsert("404", "lsn:post-abort", "tx-post-abort"), "ndjson");
    tap.onSinkBatchCommit();
    List<JsonNode> post = drainTapEvents(tap);
    JsonNode sinkEvent =
        post.stream()
            .filter(n -> "sink.event".equals(n.path("kind").asText()))
            .findFirst()
            .orElseThrow();
    assertThat(sinkEvent.hasNonNull("chunk_id"))
        .as("streaming sink.event after %s must not have chunk_id, got %s", scenario, sinkEvent)
        .isFalse();
  }

  private static ChangeEvent watermarkEvent(String token, String lsn, String txId) {
    return new ChangeEvent(
        WatermarkMetadata.tableIdFor(TABLE.databaseName()),
        OperationType.WATERMARK,
        CaptureOrigin.LOG,
        WatermarkMetadata.singletonPrimaryKey(),
        null,
        ImmutableRowImage.of(Map.of(WatermarkMetadata.TOKEN_COLUMN, token)),
        new OpaqueSourcePosition(lsn),
        txId,
        null);
  }

  private static WatermarkWindowRuntime<TestTransaction> singleWindowRuntime(
      ActiveTap tap,
      TableSchema schema,
      WatermarkWindow window,
      Optional<Chunk> chunkResult,
      List<TestTransaction> transactions,
      RuntimeException throwAfterLow) {
    Deque<TestTransaction> queue = new ArrayDeque<>(transactions);
    return new WatermarkWindowRuntime<>() {
      @Override
      public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
        @SuppressWarnings("unchecked")
        T bound = (T) Optional.of(schema.primaryKeyTupleFromLiteral("1"));
        return bound;
      }

      @Override
      public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
          TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
        tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, window.low());
        if (throwAfterLow != null) {
          throw throwAfterLow;
        }
        tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, window.high());
        @SuppressWarnings("unchecked")
        T val = (T) chunkResult;
        return new WatermarkWindowResult<>(val, window);
      }

      @Override
      public Optional<TestTransaction> readPendingTransaction() {
        return Optional.ofNullable(queue.pollFirst());
      }

      @Override
      public void acknowledge(TestTransaction transaction) {}
    };
  }

  private static ActiveTap activeTap() {
    TapConfig config = new TapConfig();
    config.setEnabled(true);
    config.setQueueCapacity(64);
    config.setStandbyThresholdMs(500);
    return new ActiveTap(config, "run-test", "source-test");
  }

  private static List<JsonNode> drainTapEvents(ActiveTap tap) throws Exception {
    List<JsonNode> out = new ArrayList<>();
    byte[] line;
    while ((line = tap.queue().poll(0, TimeUnit.MILLISECONDS)) != null) {
      out.add(MAPPER.readTree(new String(line, StandardCharsets.UTF_8)));
    }
    return out;
  }

  private static TableSchema schema() {
    return TableSchema.create(
        TABLE,
        List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
        Instant.parse("2026-03-25T00:00:00Z"));
  }

  private static ChangeEvent logInsert(String pk, String lsn, String txId) {
    ImmutableRowImage pkImage = ImmutableRowImage.of(Map.of("id", pk));
    return new ChangeEvent(
        TABLE,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        pkImage,
        null,
        pkImage,
        new OpaqueSourcePosition(lsn),
        txId,
        null);
  }

  private record TestTransaction(
      String transactionId, SourcePosition checkpointPosition, List<ChangeEvent> events)
      implements SourceTransaction<SourcePosition> {
    @Override
    public Instant commitTimestamp() {
      return Instant.parse("2026-03-25T10:05:00Z");
    }
  }

  private static final class FakeRuntime implements SourceRuntime<TestTransaction> {
    private final Deque<TestTransaction> pending;

    private FakeRuntime(List<TestTransaction> pending) {
      this.pending = new ArrayDeque<>(pending);
    }

    @Override
    public Optional<TestTransaction> readPendingTransaction() {
      return Optional.ofNullable(pending.pollFirst());
    }

    @Override
    public void acknowledge(TestTransaction transaction) {}
  }
}
