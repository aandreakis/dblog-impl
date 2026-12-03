package io.github.aandreakis.dblog.runtime.observer;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.request.ScheduledRequestBatch;
import io.github.aandreakis.dblog.core.request.TargetedRepairBatch;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ObservabilityRuntimeLoopObserverTests {

  @Test
  void incrementsTransactionAndEventCountersOnPersistedHook() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservabilityRuntimeLoopObserver<TestTx> observer =
        new ObservabilityRuntimeLoopObserver<>(new DbLogRuntimeObservability(), "mysql", registry);

    observer.onTransactionPersisted("streaming", new TestTx("tx-1", 3));
    observer.onTransactionPersisted("streaming", new TestTx("tx-2", 5));

    assertThat(
            registry
                .counter("dblog.transactions.processed", "adapter", "mysql", "stage", "streaming")
                .count())
        .isEqualTo(2.0d);
    assertThat(
            registry
                .counter("dblog.events.processed", "adapter", "mysql", "stage", "streaming")
                .count())
        .isEqualTo(8.0d);
  }

  @Test
  void recordsSinkAppendTimerAndEventCounterBySuccessOrFailure() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservabilityRuntimeLoopObserver<TestTx> observer =
        new ObservabilityRuntimeLoopObserver<>(new DbLogRuntimeObservability(), "postgres", registry);

    observer.onEventSinkAppendSucceeded(
        "streaming", Instant.parse("2026-03-01T00:00:00Z"), 10, Duration.ofMillis(7).toNanos());
    observer.onEventSinkAppendFailed(
        "streaming",
        Instant.parse("2026-03-01T00:00:01Z"),
        4,
        Duration.ofMillis(3).toNanos(),
        new IllegalStateException("boom"));

    assertThat(
            registry
                .timer(
                    "dblog.sink.append.seconds",
                    "adapter", "postgres",
                    "stage", "streaming",
                    "outcome", "success")
                .count())
        .isEqualTo(1L);
    assertThat(
            registry
                .timer(
                    "dblog.sink.append.seconds",
                    "adapter", "postgres",
                    "stage", "streaming",
                    "outcome", "failure")
                .count())
        .isEqualTo(1L);
    assertThat(
            registry
                .counter(
                    "dblog.sink.events",
                    "adapter", "postgres",
                    "stage", "streaming",
                    "outcome", "success")
                .count())
        .isEqualTo(10.0d);
    assertThat(
            registry
                .counter(
                    "dblog.sink.events",
                    "adapter", "postgres",
                    "stage", "streaming",
                    "outcome", "failure")
                .count())
        .isEqualTo(4.0d);
  }

  @Test
  void tracksPendingRequestsGauge() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservabilityRuntimeLoopObserver<TestTx> observer =
        new ObservabilityRuntimeLoopObserver<>(new DbLogRuntimeObservability(), "mysql", registry);

    observer.onPendingRequestCountChanged(3);
    assertThat(registry.find("dblog.pending.requests").gauge().value()).isEqualTo(3.0d);

    observer.onPendingRequestCountChanged(0);
    assertThat(registry.find("dblog.pending.requests").gauge().value()).isEqualTo(0.0d);

    // Negative counts are ignored (the coordinator uses -1 to mean "not yet known").
    observer.onPendingRequestCountChanged(-1);
    assertThat(registry.find("dblog.pending.requests").gauge().value()).isEqualTo(0.0d);
  }

  @Test
  void incrementsCheckpointAdvancedCounterWithReasonTag() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservabilityRuntimeLoopObserver<TestTx> observer =
        new ObservabilityRuntimeLoopObserver<>(new DbLogRuntimeObservability(), "mysql", registry);

    observer.onCheckpointAdvanced("streaming", "batched-time", new TestTx("tx-1", 1));
    observer.onCheckpointAdvanced("streaming", "stage-end", new TestTx("tx-2", 1));
    observer.onCheckpointAdvanced("streaming", "batched-time", new TestTx("tx-3", 1));

    assertThat(
            registry
                .counter(
                    "dblog.checkpoint.advanced",
                    "adapter", "mysql",
                    "stage", "streaming",
                    "reason", "batched-time")
                .count())
        .isEqualTo(2.0d);
    assertThat(
            registry
                .counter(
                    "dblog.checkpoint.advanced",
                    "adapter", "mysql",
                    "stage", "streaming",
                    "reason", "stage-end")
                .count())
        .isEqualTo(1.0d);
  }

  @Test
  void incrementsRequestBatchesCounterAndNormalizesVariableStageLabels() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservabilityRuntimeLoopObserver<TestTx> observer =
        new ObservabilityRuntimeLoopObserver<>(new DbLogRuntimeObservability(), "mysql", registry);

    TableSchema schema =
        TableSchema.create(
            new TableId("app", "public", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-03-17T00:00:00Z"));
    Chunk chunk =
        Chunk.fromMapRows(
            "req-1",
            schema.tableId().displayName(),
            schema,
            (String) null,
            List.of(Map.of("id", "1")),
            (String) null,
            true);
    DumpRequest request =
        DumpRequest.fromPrimaryKeyLiterals(
            "req-1", DumpScope.PRIMARY_KEYS, schema.tableId(), schema, List.of("1"));
    TestTx checkpointTx = new TestTx("tx-1", 1);
    TargetedRepairBatch<TestTx> repairBatch =
        new TargetedRepairBatch<>(
            request,
            chunk,
            new WatermarkWindow(new WatermarkToken("lw"), new WatermarkToken("hw")),
            List.of(),
            List.of(),
            checkpointTx);
    ScheduledRequestBatch<TestTx> batch =
        ScheduledRequestBatch.targetedRepair(request, repairBatch);

    observer.onRequestBatch(batch);
    observer.onRequestBatch(batch);

    assertThat(
            registry
                .counter(
                    "dblog.request.batches",
                    "adapter", "mysql",
                    "scope", "PRIMARY_KEYS",
                    "finalBatch", "true")
                .count())
        .isEqualTo(2.0d);

    // Also confirm the stage-label normalization: request-batch-req-1 collapses to request-batch.
    observer.onTransactionPersisted("request-batch-req-1", new TestTx("tx-x", 2));
    observer.onTransactionPersisted("request-batch-req-2", new TestTx("tx-y", 3));
    assertThat(
            registry
                .counter(
                    "dblog.transactions.processed",
                    "adapter", "mysql",
                    "stage", "request-batch")
                .count())
        .isEqualTo(2.0d);
  }

  @Test
  void exposesSourceQueueDepthGauge() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    DbLogRuntimeObservability observability = new DbLogRuntimeObservability();
    new ObservabilityRuntimeLoopObserver<TestTx>(observability, "mysql", registry);

    // With no flow-control provider wired, queueDepth is 0 on the unavailable snapshot.
    assertThat(registry.find("dblog.source.queue.depth").gauge().value()).isEqualTo(0.0d);
  }

  @Test
  void onInWindowLogBatchIncrementsTransactionEventAndPerTableLogRowCounters() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservabilityRuntimeLoopObserver<TestTx> observer =
        new ObservabilityRuntimeLoopObserver<>(new DbLogRuntimeObservability(), "postgres", registry);

    TableId widgets = new TableId("app", "public", "widgets");
    TableId orders = new TableId("app", "public", "orders");
    TableId heartbeats = new TableId("app", "dblog_meta", "heartbeats");
    ChangeEvent w1 =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            widgets,
            io.github.aandreakis.dblog.core.model.OperationType.UPDATE,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 1),
            null,
            Map.of("id", 1),
            new OpaqueSourcePosition("lsn:1"),
            "tx-in-win",
            null);
    ChangeEvent o1 =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            orders,
            io.github.aandreakis.dblog.core.model.OperationType.INSERT,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 2),
            null,
            Map.of("id", 2),
            new OpaqueSourcePosition("lsn:2"),
            "tx-in-win",
            null);
    ChangeEvent hb =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            heartbeats,
            io.github.aandreakis.dblog.core.model.OperationType.HEARTBEAT,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 1),
            null,
            Map.of("id", 1),
            new OpaqueSourcePosition("lsn:3"),
            "tx-in-win",
            null);

    observer.onInWindowLogBatch("req-42", widgets, new TestTx("tx-in-win", 3), List.of(w1, o1, hb));

    assertThat(
            registry
                .counter("dblog.transactions.processed", "adapter", "postgres", "stage", "request-batch")
                .count())
        .isEqualTo(1.0d);
    assertThat(
            registry
                .counter("dblog.events.processed", "adapter", "postgres", "stage", "request-batch")
                .count())
        .isEqualTo(3.0d);
    assertThat(
            registry
                .counter(
                    "dblog.dump.rows.emitted.total",
                    "adapter",
                    "postgres",
                    "origin",
                    "LOG",
                    "table",
                    widgets.displayName())
                .count())
        .isEqualTo(1.0d);
    assertThat(
            registry
                .counter(
                    "dblog.dump.rows.emitted.total",
                    "adapter",
                    "postgres",
                    "origin",
                    "LOG",
                    "table",
                    orders.displayName())
                .count())
        .isEqualTo(1.0d);
    assertThat(
            registry
                .find("dblog.dump.rows.emitted.total")
                .tag("table", heartbeats.displayName())
                .counter())
        .isNull();
  }

  @Test
  void sinkApplySucceededPreservesLastAppliedSourcePositionWhenNullAndPopulatesFromPump()
      throws Exception {
    DbLogRuntimeObservability observability = new DbLogRuntimeObservability();
    observability.sinkUp();
    observability.sinkApplySucceeded("lsn:42", "2026-04-01T00:00:00Z");
    observability.sinkApplySucceeded(null, "2026-04-01T00:00:01Z");
    assertThat(observability.sinkStatus().lastAppliedSourcePosition()).isEqualTo("lsn:42");
    assertThat(observability.sinkStatus().lastApplySuccessAt()).isEqualTo("2026-04-01T00:00:01Z");

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservabilityRuntimeLoopObserver<TestTx> observer =
        new ObservabilityRuntimeLoopObserver<>(observability, "postgres", registry);
    TableId widgets = new TableId("app", "public", "widgets");
    TableId heartbeats = new TableId("app", "dblog_meta", "heartbeats");
    ChangeEvent userEvent =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            widgets,
            io.github.aandreakis.dblog.core.model.OperationType.UPDATE,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 1),
            null,
            Map.of("id", 1),
            new OpaqueSourcePosition("lsn:100"),
            "tx-1",
            null);
    ChangeEvent heartbeatEvent =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            heartbeats,
            io.github.aandreakis.dblog.core.model.OperationType.HEARTBEAT,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 1),
            null,
            Map.of("id", 1),
            new OpaqueSourcePosition("lsn:101"),
            "tx-2",
            null);

    java.util.ArrayDeque<TestTx> queue =
        new java.util.ArrayDeque<>(
            List.of(
                new TestTx("tx-1", 1, List.of(userEvent)),
                new TestTx("tx-2", 1, List.of(heartbeatEvent))));
    io.github.aandreakis.dblog.adapter.api.SourceRuntime<TestTx> runtime =
        new io.github.aandreakis.dblog.adapter.api.SourceRuntime<>() {
          @Override
          public java.util.Optional<TestTx> readPendingTransaction() {
            return java.util.Optional.ofNullable(queue.pollFirst());
          }

          @Override
          public void acknowledge(TestTx transaction) {}
        };
    io.github.aandreakis.dblog.runtime.loop.RuntimeStreamingPump<TestTx> pump =
        new io.github.aandreakis.dblog.runtime.loop.RuntimeStreamingPump<>(
            runtime,
            events -> {},
            io.github.aandreakis.dblog.core.checkpoint.CheckpointFlushPolicy.defaults(),
            observer,
            io.github.aandreakis.dblog.tap.NoopTap.INSTANCE);

    pump.drainStreaming("streaming", Duration.ofMillis(20));

    assertThat(observability.sinkStatus().lastAppliedSourcePosition()).isEqualTo("lsn:100");
    String appliedAfterUserEvent = observability.sinkStatus().lastApplySuccessAt();
    assertThat(appliedAfterUserEvent).isNotNull();

    // Control-only batch must preserve lastAppliedSourcePosition and not overwrite apply time.
    queue.add(new TestTx("tx-3", 1, List.of(heartbeatEvent)));
    Thread.sleep(5L);
    pump.drainStreaming("streaming", Duration.ofMillis(20));
    assertThat(observability.sinkStatus().lastAppliedSourcePosition()).isEqualTo("lsn:100");
    assertThat(observability.sinkStatus().lastApplySuccessAt()).isEqualTo(appliedAfterUserEvent);
  }

  @Test
  void onRequestBatchSkipsChunkCounterForDrainOnlyBatchIgnoresControlEventsAndGroupsLogRowsByTable() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservabilityRuntimeLoopObserver<TestTx> observer =
        new ObservabilityRuntimeLoopObserver<>(new DbLogRuntimeObservability(), "postgres", registry);

    TableId widgets = new TableId("app", "public", "widgets");
    TableId orders = new TableId("app", "public", "orders");
    TableId meta = new TableId("app", "dblog_meta", "watermarks");
    DumpRequest request = new DumpRequest("req-drain", DumpScope.TABLE, widgets, List.of());

    ChangeEvent widgetLog =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            widgets,
            io.github.aandreakis.dblog.core.model.OperationType.UPDATE,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 1),
            null,
            Map.of("id", 1),
            new OpaqueSourcePosition("lsn:1"),
            "tx-1",
            null);
    ChangeEvent orderLog =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            orders,
            io.github.aandreakis.dblog.core.model.OperationType.INSERT,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 2),
            null,
            Map.of("id", 2),
            new OpaqueSourcePosition("lsn:2"),
            "tx-1",
            null);
    ChangeEvent watermark =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            meta,
            io.github.aandreakis.dblog.core.model.OperationType.WATERMARK,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 1),
            null,
            Map.of("token", "hw"),
            new OpaqueSourcePosition("lsn:3"),
            "tx-1",
            null);
    ChangeEvent heartbeat =
        io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures.fromRowMaps(
            meta,
            io.github.aandreakis.dblog.core.model.OperationType.HEARTBEAT,
            io.github.aandreakis.dblog.core.model.CaptureOrigin.LOG,
            Map.of("id", 1),
            null,
            Map.of("token", "hb"),
            new OpaqueSourcePosition("lsn:4"),
            "tx-1",
            null);

    var drainOutcome =
        new io.github.aandreakis.dblog.core.request.DumpWindowDrainBatch<>(
            "req-drain",
            widgets,
            new WatermarkWindow(new WatermarkToken("lw"), new WatermarkToken("hw")),
            List.of(widgetLog, orderLog, watermark, heartbeat),
            new TestTx("tx-hw", 4));
    ScheduledRequestBatch<TestTx> batch = ScheduledRequestBatch.table(request, drainOutcome);

    observer.onRequestBatch(batch);

    assertThat(registry.find("dblog.dump.chunks.completed.total").counter()).isNull();
    assertThat(
            registry
                .counter(
                    "dblog.dump.rows.emitted.total",
                    "adapter",
                    "postgres",
                    "origin",
                    "LOG",
                    "table",
                    widgets.displayName())
                .count())
        .isEqualTo(1.0d);
    assertThat(
            registry
                .counter(
                    "dblog.dump.rows.emitted.total",
                    "adapter",
                    "postgres",
                    "origin",
                    "LOG",
                    "table",
                    orders.displayName())
                .count())
        .isEqualTo(1.0d);
    assertThat(
            registry
                .find("dblog.dump.rows.emitted.total")
                .tag("table", meta.displayName())
                .counter())
        .isNull();
  }

  private record TestTx(String transactionId, int eventCount, List<ChangeEvent> events)
      implements SourceTransaction<SourcePosition> {
    private TestTx(String transactionId, int eventCount) {
      this(transactionId, eventCount, List.of());
    }

    @Override
    public SourcePosition checkpointPosition() {
      return new OpaqueSourcePosition("lsn:" + transactionId);
    }

    @Override
    public Instant commitTimestamp() {
      return Instant.parse("2026-03-01T00:00:00Z");
    }
  }
}
