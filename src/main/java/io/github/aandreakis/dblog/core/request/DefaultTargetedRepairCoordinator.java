package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.reconcile.WindowReconciler;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.SchemaPolicyEngine;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.tap.Tap;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * Coordinates a targeted primary-key repair through one source watermark window.
 *
 * <p>Reuses the same Algorithm 1 machinery as {@link DefaultDumpWindowCoordinator}: opens a
 * watermark window, issues a single bounded SELECT for the requested keys, drives queued log
 * transactions through {@link WindowReconciler} until the matching high watermark is observed,
 * and emits the surviving rows. Unlike a dump request, there is no chunk loop — one
 * {@link #coordinate} call covers all requested keys at once.
 *
 * <p>Repair semantics:
 *
 * <ul>
 *   <li>Keys absent from the source at SELECT time are reported as missing in the result;
 *       in-window log events that committed between LW and HW still flow to the sink so a row
 *       that was deleted concurrently does not get destructively popped from the source queue.
 *   <li>Schema drift detected against the request's current selected-column contract
 *       short-circuits via {@link io.github.aandreakis.dblog.core.schema.SchemaPolicyEngine}
 *       in {@code acceptCompatibleChunk}, after the in-window SELECT returns and before any
 *       reconciler session is opened. The chunk is rejected with a
 *       {@link io.github.aandreakis.dblog.core.schema.SchemaDriftException}; the LW/HW
 *       already written to {@code dblog_meta.watermarks} become orphan tokens that
 *       {@link WindowReconciler}'s run-id stale-token mechanism drains on a subsequent request.
 *   <li>Per-request validation is narrow: scope must be {@code PRIMARY_KEYS} and the supplied
 *       schema's tableId must match the request. Literal canonicalization happens earlier at
 *       submission via
 *       {@link io.github.aandreakis.dblog.core.schema.TableSchema#primaryKeyTuplesFromLiterals}.
 * </ul>
 *
 * <p>The repair is single-shot: there is no persisted progress record to resume from. A failed
 * repair (timeout, schema drift, source error) does not modify user-table state; any LW/HW
 * already written to {@code dblog_meta.watermarks} become stale tokens drained on the next
 * request. The streaming checkpoint is not advanced through the failed window, so streaming
 * CDC resumes from the same position and the operator can resubmit.
 */
public final class DefaultTargetedRepairCoordinator<TX extends SourceTransaction<?>>
    implements TargetedRepairCoordinator<TX> {
  private final String adapterLabel;
  private final WatermarkWindowRuntime<TX> runtime;
  private final SourceChunkReader chunkReader;
  private final WindowReconciler windowReconciler;
  private final SchemaPolicyEngine schemaPolicyEngine;
  private final WindowTransactionWaiter<TX> transactionWaiter;
  private final Tap tap;

  public DefaultTargetedRepairCoordinator(
      String adapterLabel,
      String transactionLabel,
      WatermarkWindowRuntime<TX> runtime,
      SourceChunkReader chunkReader,
      WindowReconciler windowReconciler,
      Duration transactionWaitTimeout,
      Duration pollInterval,
      Tap tap) {
    this(
        adapterLabel,
        transactionLabel,
        runtime,
        chunkReader,
        windowReconciler,
        transactionWaitTimeout,
        WindowTransactionWaiter.defaultMaxWindowDuration(transactionWaitTimeout),
        pollInterval,
        tap,
        System::nanoTime,
        WindowTransactionWaiter.Sleeper.threadSleep());
  }

  public DefaultTargetedRepairCoordinator(
      String adapterLabel,
      String transactionLabel,
      WatermarkWindowRuntime<TX> runtime,
      SourceChunkReader chunkReader,
      WindowReconciler windowReconciler,
      Duration transactionWaitTimeout,
      Duration maxWindowDuration,
      Duration pollInterval,
      Tap tap) {
    this(
        adapterLabel,
        transactionLabel,
        runtime,
        chunkReader,
        windowReconciler,
        transactionWaitTimeout,
        maxWindowDuration,
        pollInterval,
        tap,
        System::nanoTime,
        WindowTransactionWaiter.Sleeper.threadSleep());
  }

  DefaultTargetedRepairCoordinator(
      String adapterLabel,
      String transactionLabel,
      WatermarkWindowRuntime<TX> runtime,
      SourceChunkReader chunkReader,
      WindowReconciler windowReconciler,
      Duration transactionWaitTimeout,
      Duration pollInterval,
      Tap tap,
      LongSupplier nanoClock,
      WindowTransactionWaiter.Sleeper sleeper) {
    this(
        adapterLabel,
        transactionLabel,
        runtime,
        chunkReader,
        windowReconciler,
        transactionWaitTimeout,
        WindowTransactionWaiter.defaultMaxWindowDuration(transactionWaitTimeout),
        pollInterval,
        tap,
        nanoClock,
        sleeper);
  }

  DefaultTargetedRepairCoordinator(
      String adapterLabel,
      String transactionLabel,
      WatermarkWindowRuntime<TX> runtime,
      SourceChunkReader chunkReader,
      WindowReconciler windowReconciler,
      Duration transactionWaitTimeout,
      Duration maxWindowDuration,
      Duration pollInterval,
      Tap tap,
      LongSupplier nanoClock,
      WindowTransactionWaiter.Sleeper sleeper) {
    this.adapterLabel = requireNonBlank(adapterLabel, "adapterLabel");
    String requiredTransactionLabel = requireNonBlank(transactionLabel, "transactionLabel");
    this.runtime = Objects.requireNonNull(runtime, "runtime");
    this.chunkReader = Objects.requireNonNull(chunkReader, "chunkReader");
    this.windowReconciler = Objects.requireNonNull(windowReconciler, "windowReconciler");
    this.schemaPolicyEngine = new SchemaPolicyEngine();
    this.transactionWaiter =
        new WindowTransactionWaiter<>(
            this.adapterLabel,
            requiredTransactionLabel,
            "targeted repair window",
            this.runtime,
            transactionWaitTimeout,
            maxWindowDuration,
            pollInterval,
            nanoClock,
            sleeper);
    this.tap = Objects.requireNonNull(tap, "tap");
  }

  @Override
  public Duration transactionWaitTimeout() {
    return transactionWaiter.idleWaitTimeout();
  }

  public Duration maxWindowDuration() {
    return transactionWaiter.maxWindowDuration();
  }

  @Override
  public TargetedRepairResult<TX> coordinate(DumpRequest request, TableSchema schema) {
    return coordinate(request, schema, new WindowLogConsumer.Buffering<>());
  }

  @Override
  public TargetedRepairResult<TX> coordinate(
      DumpRequest request, TableSchema schema, WindowLogConsumer<TX> logConsumer) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(schema, "schema");
    Objects.requireNonNull(logConsumer, "logConsumer");
    validateRequest(request, schema);

    List<PrimaryKeyTuple> canonicalRequestedKeys = canonicalRequestedKeys(request.primaryKeyTuples());

    // Single SELECT inside the watermark window (paper Algorithm 1 step 3). An empty result
    // means none of the requested primary keys currently exist; report all as missing. We
    // still drive the in-flight transactions through a reconciler session so log events that
    // committed before the HW reach the sink (they would otherwise be destructively popped
    // from the source queue by an HW-search loop).
    try {
      OpenedWindow opened = openWindow(request, schema, canonicalRequestedKeys);
      if (opened.chunk().isEmpty()) {
        TargetedRepairDrainBatch<TX> drain =
            readUntilDrainComplete(request, schema, opened, canonicalRequestedKeys, logConsumer);
        return new TargetedRepairResult<>(Optional.of(drain), canonicalRequestedKeys);
      }

      Chunk chunk = opened.chunk().orElseThrow();
      runtime.updateCapturedSchema(chunk.schema());
      List<PrimaryKeyTuple> missingPrimaryKeys = missingRequestedKeys(canonicalRequestedKeys, chunk);
      tap.onChunkSelected(request.requestId(), chunk);
      TargetedRepairBatch<TX> batch =
          readUntilRepairComplete(request, chunk, opened, missingPrimaryKeys, logConsumer);
      return new TargetedRepairResult<>(Optional.of(batch), missingPrimaryKeys);
    } catch (RuntimeException | Error ex) {
      if (!hasConsumedLogEventsToFlush(ex)) {
        tap.onChunkAborted();
      }
      throw ex;
    }
  }

  /**
   * Runs the window call and opens its reconciliation session. This is the only place that opens a
   * repair window, and nothing between the two reads the log: the session must see only events
   * read after the window call started (the {@link WindowReconciler} precondition). The only work
   * in between is in memory: recording the runtime's run id and the schema check of the selected
   * rows, which decides the chunk the session buffers.
   */
  private OpenedWindow openWindow(
      DumpRequest request, TableSchema schema, List<PrimaryKeyTuple> canonicalRequestedKeys) {
    WatermarkWindowResult<Optional<Chunk>> windowResult =
        executeSql(
            () ->
                runtime.executeChunkReadInWatermarkWindow(
                    schema.tableId(),
                    chunkReader,
                    (reader, window) ->
                        reader.targetedPrimaryKeyTuples(
                            request.requestId(), schema, canonicalRequestedKeys)),
            "coordinate targeted primary keys within watermark window");
    String windowRunId = runtime.currentRunId();
    Optional<Chunk> chunk = windowResult.value().map(selected -> acceptCompatibleChunk(schema, selected));
    WindowReconciler.ReconciliationSession session =
        windowReconciler.openSession(
            chunk.orElseGet(() -> Chunk.drainOnly(request.requestId(), schema)),
            windowResult.window(),
            windowRunId);
    return new OpenedWindow(windowResult.window(), chunk, windowRunId, session);
  }

  @Override
  public void acknowledge(TargetedRepairOutcome<TX> outcome) {
    Objects.requireNonNull(outcome, "outcome");
    if (outcome instanceof TargetedRepairBatch<TX> batch) {
      try {
        executeSql(
            () -> {
              runtime.acknowledge(batch.checkpointTransaction());
              return null;
            },
            "acknowledge targeted repair batch");
      } catch (RuntimeException | Error ex) {
        tap.onChunkAborted();
        throw ex;
      }
      tap.onChunkCompleted(
          batch.request().requestId(),
          batch.chunk(),
          batch.emittedEvents(),
          batch.checkpointTransaction().checkpointPosition());
      return;
    }
    if (outcome instanceof TargetedRepairDrainBatch<TX> drain) {
      try {
        executeSql(
            () -> {
              runtime.acknowledge(drain.checkpointTransaction());
              return null;
            },
            "acknowledge drained targeted repair window");
      } finally {
        tap.onChunkAborted();
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported TargetedRepairOutcome subtype: " + outcome.getClass().getName());
  }

  /**
   * Drives a {@link WindowReconciler.ReconciliationSession} across an empty-chunk drain window.
   * The session handles LW/HW state transitions via the reconciler's strict state machine and
   * forwards every non-watermark log event committed before the HW through {@code logConsumer}, so
   * nothing is lost when the targeted-primary-key SELECT returned zero rows.
   */
  private TargetedRepairDrainBatch<TX> readUntilDrainComplete(
      DumpRequest request,
      TableSchema schema,
      OpenedWindow opened,
      List<PrimaryKeyTuple> missingPrimaryKeys,
      WindowLogConsumer<TX> logConsumer) {
    WindowTransactionWaiter.ReconciledWindow<TX> reconciled =
        transactionWaiter.reconcileUntilHigh(
            request.requestId(), schema.tableId(), opened.runId(), opened.session(), logConsumer);
    return new TargetedRepairDrainBatch<>(
        request,
        opened.window(),
        missingPrimaryKeys,
        reconciled.finalBatchEvents(),
        reconciled.checkpointTransaction());
  }

  private TargetedRepairBatch<TX> readUntilRepairComplete(
      DumpRequest request,
      Chunk chunk,
      OpenedWindow opened,
      List<PrimaryKeyTuple> missingPrimaryKeys,
      WindowLogConsumer<TX> logConsumer) {
    WindowTransactionWaiter.ReconciledWindow<TX> reconciled =
        transactionWaiter.reconcileUntilHigh(
            request.requestId(),
            chunk.schema().tableId(),
            opened.runId(),
            opened.session(),
            logConsumer);
    return new TargetedRepairBatch<>(
        request,
        chunk,
        opened.window(),
        missingPrimaryKeys,
        reconciled.finalBatchEvents(),
        reconciled.checkpointTransaction());
  }

  private static List<PrimaryKeyTuple> canonicalRequestedKeys(List<PrimaryKeyTuple> requestedKeys) {
    LinkedHashSet<PrimaryKeyTuple> deduped = new LinkedHashSet<>(requestedKeys);
    return List.copyOf(deduped);
  }

  private static List<PrimaryKeyTuple> missingRequestedKeys(
      List<PrimaryKeyTuple> requestedKeys, Chunk chunk) {
    List<PrimaryKeyTuple> matchedRequestedKeys = chunk.matchedRequestedPrimaryKeyTuples();
    LinkedHashSet<PrimaryKeyTuple> foundKeys =
        new LinkedHashSet<>(
            matchedRequestedKeys.isEmpty()
                ? chunk.rowPrimaryKeyTuples()
                : matchedRequestedKeys);
    List<PrimaryKeyTuple> missing = new ArrayList<>();
    for (PrimaryKeyTuple requestedKey : requestedKeys) {
      if (!foundKeys.contains(requestedKey)) {
        missing.add(requestedKey);
      }
    }
    return List.copyOf(missing);
  }

  private void validateRequest(DumpRequest request, TableSchema schema) {
    if (request.scope() != DumpScope.PRIMARY_KEYS) {
      throw new IllegalArgumentException(
          adapterLabel + " targeted repair requests must use PRIMARY_KEYS scope");
    }
    if (!Objects.equals(request.tableId(), schema.tableId())) {
      throw new IllegalArgumentException(
          adapterLabel
              + " targeted repair request table does not match the supplied schema: expected "
              + request.tableId()
              + " but was "
              + schema.tableId().displayName());
    }
  }

  private Chunk acceptCompatibleChunk(TableSchema currentSchema, Chunk chunk) {
    Objects.requireNonNull(currentSchema, "currentSchema");
    Objects.requireNonNull(chunk, "chunk");
    TableSchema reconciled =
        schemaPolicyEngine.reconcileStrict(currentSchema, chunk.schema(), "targeted repair read");
    return chunk.schema().equals(reconciled) ? chunk : chunk.withSchema(reconciled);
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private record OpenedWindow(
      WatermarkWindow window,
      Optional<Chunk> chunk,
      String runId,
      WindowReconciler.ReconciliationSession session) {}

  @FunctionalInterface
  private interface SqlAction<T> {
    T run() throws Exception;
  }

  private <T> T executeSql(SqlAction<T> action, String label) {
    try {
      return action.run();
    } catch (RuntimeException ex) {
      throw ex;
    } catch (Exception ex) {
      throw executionFailure(label, ex);
    }
  }

  private static boolean hasConsumedLogEventsToFlush(Throwable failure) {
    return failure instanceof CoreRequestExecutionException executionFailure
        && !executionFailure.consumedLogEvents().isEmpty();
  }

  private CoreRequestExecutionException executionFailure(String label, Exception cause) {
    return new CoreRequestExecutionException(
        adapterLabel + " failed to " + label + " during targeted repair coordination", cause);
  }
}
