package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.reconcile.WindowReconciler;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.SchemaDriftException;
import io.github.aandreakis.dblog.core.schema.SchemaPolicyEngine;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.api.DumpProgressRepository;
import io.github.aandreakis.dblog.state.api.SchemaStateRepository;
import io.github.aandreakis.dblog.tap.Tap;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * Coordinates one range chunk of a dump request inside a source watermark window.
 *
 * <p>For each table/request it captures a request-scoped upper-bound primary key once, selects the
 * next chunk strictly above the last completed key and at or below that bound, and reconciles
 * queued log transactions through {@link WindowReconciler} until the matching high watermark is
 * observed.
 *
 * <p>Restart semantics are chunk-boundary based: if persisted progress still shows an active
 * chunk, the coordinator clears that in-flight window state and retries from the last completed
 * primary key. Source checkpoint advancement happens only after completed-chunk progress is
 * durable.
 */
public final class DefaultDumpWindowCoordinator<TX extends SourceTransaction<?>>
    implements DumpWindowCoordinator<TX> {
  private final String adapterLabel;
  private final WatermarkWindowRuntime<TX> runtime;
  private final DumpProgressRepository dumpProgress;
  private final SchemaStateRepository schemas;
  private final SourceChunkReader chunkReader;
  private final WindowReconciler windowReconciler;
  private final SchemaPolicyEngine schemaPolicyEngine;
  private final WindowTransactionWaiter<TX> transactionWaiter;
  private final Tap tap;

  public DefaultDumpWindowCoordinator(
      String adapterLabel,
      String transactionLabel,
      WatermarkWindowRuntime<TX> runtime,
      DumpProgressRepository dumpProgress,
      SchemaStateRepository schemas,
      SourceChunkReader chunkReader,
      WindowReconciler windowReconciler,
      Duration transactionWaitTimeout,
      Duration pollInterval,
      Tap tap) {
    this(
        adapterLabel,
        transactionLabel,
        runtime,
        dumpProgress,
        schemas,
        chunkReader,
        windowReconciler,
        transactionWaitTimeout,
        WindowTransactionWaiter.defaultMaxWindowDuration(transactionWaitTimeout),
        pollInterval,
        tap,
        System::nanoTime,
        WindowTransactionWaiter.Sleeper.threadSleep());
  }

  public DefaultDumpWindowCoordinator(
      String adapterLabel,
      String transactionLabel,
      WatermarkWindowRuntime<TX> runtime,
      DumpProgressRepository dumpProgress,
      SchemaStateRepository schemas,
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
        dumpProgress,
        schemas,
        chunkReader,
        windowReconciler,
        transactionWaitTimeout,
        maxWindowDuration,
        pollInterval,
        tap,
        System::nanoTime,
        WindowTransactionWaiter.Sleeper.threadSleep());
  }

  DefaultDumpWindowCoordinator(
      String adapterLabel,
      String transactionLabel,
      WatermarkWindowRuntime<TX> runtime,
      DumpProgressRepository dumpProgress,
      SchemaStateRepository schemas,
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
        dumpProgress,
        schemas,
        chunkReader,
        windowReconciler,
        transactionWaitTimeout,
        WindowTransactionWaiter.defaultMaxWindowDuration(transactionWaitTimeout),
        pollInterval,
        tap,
        nanoClock,
        sleeper);
  }

  DefaultDumpWindowCoordinator(
      String adapterLabel,
      String transactionLabel,
      WatermarkWindowRuntime<TX> runtime,
      DumpProgressRepository dumpProgress,
      SchemaStateRepository schemas,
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
    this.dumpProgress = Objects.requireNonNull(dumpProgress, "dumpProgress");
    this.schemas = Objects.requireNonNull(schemas, "schemas");
    this.chunkReader = Objects.requireNonNull(chunkReader, "chunkReader");
    this.windowReconciler = Objects.requireNonNull(windowReconciler, "windowReconciler");
    this.schemaPolicyEngine = new SchemaPolicyEngine();
    this.transactionWaiter =
        new WindowTransactionWaiter<>(
            this.adapterLabel,
            requiredTransactionLabel,
            "dump window",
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
  public Optional<DumpWindowOutcome<TX>> coordinateNextTableChunk(
      String jobId, TableSchema schema, int chunkSize) {
    return coordinateNextTableChunk(
        jobId, schema, chunkSize, new WindowLogConsumer.Buffering<>());
  }

  @Override
  public Optional<DumpWindowOutcome<TX>> coordinateNextTableChunk(
      String jobId, TableSchema schema, int chunkSize, WindowLogConsumer<TX> logConsumer) {
    requireNonBlank(jobId, "jobId");
    Objects.requireNonNull(schema, "schema");
    Objects.requireNonNull(logConsumer, "logConsumer");
    if (chunkSize <= 0) {
      throw new IllegalArgumentException("chunkSize must be > 0");
    }

    LoadedDumpProgress loaded = loadProgress(jobId, schema);
    DumpTableProgress progress = loaded.progress();
    if (progress.hasActiveChunk()) {
      DumpTableProgress restarted = progress.restartFromLastCompletedBoundary();
      dumpProgress.save(restarted);
      progress = restarted;
    }
    progress = reconcileProgressSchema(progress, schema);
    if (!loaded.persisted()) {
      Optional<PrimaryKeyTuple> requestUpperBoundPrimaryKey =
          executeSql(
              () ->
                  runtime.executeChunkRead(
                      schema.tableId(),
                      chunkReader,
                      reader -> reader.tableScanUpperBoundPrimaryKeyTuple(schema)),
              "read request upper bound primary key");
      progress = progress.captureRequestUpperBound(requestUpperBoundPrimaryKey.orElse(null));
      dumpProgress.save(progress);
    }
    boolean activeProgressPersisted = false;
    boolean windowAttemptStarted = false;
    try {
      if (hasReachedRequestUpperBound(progress, schema)) {
        return Optional.empty();
      }

      PrimaryKeyTuple resumeAfterPrimaryKey = progress.resumeAfterPrimaryKeyTuple();
      PrimaryKeyTuple requestUpperBoundPrimaryKey = progress.requestUpperBoundPrimaryKeyTuple();

      // Single SELECT inside the watermark window (paper Algorithm 1 step 3). An empty result
      // means either the table has been fully dumped or concurrent deletes drained the tail
      // after the last chunk's HW; either way this request has no remaining dump work for this
      // table. We still drive the in-flight transactions through a reconciler session so log
      // events that committed before the HW reach the sink (they would otherwise be
      // destructively popped from the source queue by an HW-search loop).
      windowAttemptStarted = true;
      OpenedWindow opened =
          openWindow(jobId, schema, resumeAfterPrimaryKey, requestUpperBoundPrimaryKey, chunkSize);
      if (opened.chunk().isEmpty()) {
        return Optional.of(readUntilDrainComplete(jobId, schema, opened, logConsumer));
      }

      Chunk chunk = opened.chunk().orElseThrow();
      runtime.updateCapturedSchema(chunk.schema());
      progress = progress.withAcceptedSchema(chunk.schema());
      DumpTableProgress activeProgress = progress.beginChunk(chunk, opened.window());
      dumpProgress.save(activeProgress);
      activeProgressPersisted = true;
      tap.onChunkSelected(jobId, chunk);
      return Optional.of(readUntilChunkComplete(activeProgress, chunk, opened, logConsumer));
    } catch (RuntimeException | Error ex) {
      rollbackFreshProgressIfNeeded(
          loaded.persisted(),
          activeProgressPersisted,
          jobId,
          schema.tableId().displayName(),
          ex);
      if (windowAttemptStarted && !hasConsumedLogEventsToFlush(ex)) {
        tap.onChunkAborted();
      }
      throw ex;
    }
  }

  @Override
  public void abortActiveChunk(String jobId, TableSchema schema) {
    requireNonBlank(jobId, "jobId");
    Objects.requireNonNull(schema, "schema");
    dumpProgress
        .load(jobId, schema.tableId().displayName())
        .filter(DumpTableProgress::hasActiveChunk)
        .map(DumpTableProgress::restartFromLastCompletedBoundary)
        .ifPresent(dumpProgress::save);
  }

  @Override
  public boolean hasRemainingTableWork(String jobId, TableSchema schema, int chunkSize) {
    requireNonBlank(jobId, "jobId");
    Objects.requireNonNull(schema, "schema");
    if (chunkSize <= 0) {
      throw new IllegalArgumentException("chunkSize must be > 0");
    }

    LoadedDumpProgress loaded = loadProgress(jobId, schema);
    DumpTableProgress progress = loaded.progress();
    if (progress.hasActiveChunk()) {
      return true;
    }
    progress = reconcileProgressSchema(progress, schema);
    if (!loaded.persisted()) {
      Optional<PrimaryKeyTuple> requestUpperBoundPrimaryKey =
          executeSql(
              () ->
                  runtime.executeChunkRead(
                      schema.tableId(),
                      chunkReader,
                      reader -> reader.tableScanUpperBoundPrimaryKeyTuple(schema)),
              "read request upper bound primary key");
      progress = progress.captureRequestUpperBound(requestUpperBoundPrimaryKey.orElse(null));
      dumpProgress.save(progress);
    }
    try {
      if (hasReachedRequestUpperBound(progress, schema)) {
        return false;
      }
      PrimaryKeyTuple resumeAfterPrimaryKey = progress.resumeAfterPrimaryKeyTuple();
      PrimaryKeyTuple requestUpperBoundPrimaryKey = progress.requestUpperBoundPrimaryKeyTuple();
      return executeSql(
              () ->
                  runtime.executeChunkRead(
                      schema.tableId(),
                      chunkReader,
                      reader ->
                          reader.nextTableChunk(
                              jobId,
                              schema,
                              resumeAfterPrimaryKey,
                              requestUpperBoundPrimaryKey,
                              chunkSize)),
              "check remaining table work")
          .isPresent();
    } catch (RuntimeException | Error ex) {
      rollbackFreshProgressIfNeeded(
          loaded.persisted(), false, jobId, schema.tableId().displayName(), ex);
      throw ex;
    }
  }

  /**
   * Persists completed-chunk progress before acknowledging the source transaction that carried the
   * matching high watermark. This ordering is load-bearing for restart safety: DBLog must never
   * advance the live checkpoint past work whose local recovery boundary was not yet durable.
   *
   * <p>Drain-only outcomes skip progress persistence (there was no chunk to complete) and jump
   * straight to the source-checkpoint advance.
   */
  @Override
  public void acknowledgeCompletedBatch(DumpWindowOutcome<TX> outcome) {
    Objects.requireNonNull(outcome, "outcome");
    if (outcome instanceof DumpWindowBatch<TX> batch) {
      try {
        dumpProgress.save(batch.activeProgress().completeChunk(batch.chunk()));
        executeSql(
            () -> {
              runtime.acknowledge(batch.checkpointTransaction());
              return null;
            },
            "acknowledge completed dump window batch");
      } catch (RuntimeException | Error ex) {
        tap.onChunkAborted();
        throw ex;
      }
      tap.onChunkCompleted(
          batch.chunk().jobId(),
          batch.chunk(),
          batch.emittedEvents(),
          batch.checkpointTransaction().checkpointPosition());
      return;
    }
    if (outcome instanceof DumpWindowDrainBatch<TX> drain) {
      // Empty-chunk drain still counts as "table is done for this request": mark progress at
      // the persisted upper bound so the next coordinator call short-circuits via
      // hasReachedRequestUpperBound. Without this, ALL_TABLES scheduling would re-open a drain
      // window on the same table forever (TABLE scope is protected by the finalRequestBatch
      // ack path, but this keeps both scopes idempotent on restart).
      try {
        String tableName = drain.tableId().displayName();
        dumpProgress
            .load(drain.jobId(), tableName)
            .map(DumpTableProgress::completeAtRequestUpperBound)
            .ifPresent(dumpProgress::save);
        executeSql(
            () -> {
              runtime.acknowledge(drain.checkpointTransaction());
              return null;
            },
            "acknowledge drained dump window");
      } finally {
        tap.onChunkAborted();
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported DumpWindowOutcome subtype: " + outcome.getClass().getName());
  }

  private LoadedDumpProgress loadProgress(String jobId, TableSchema schema) {
    String tableName = schema.tableId().displayName();
    Optional<DumpTableProgress> maybeProgress = dumpProgress.load(jobId, tableName);
    if (maybeProgress.isEmpty()) {
      return new LoadedDumpProgress(
          DumpTableProgress.initial(jobId, tableName, schema.fingerprint()), false);
    }
    return new LoadedDumpProgress(maybeProgress.orElseThrow(), true);
  }

  private void rollbackFreshProgressIfNeeded(
      boolean hadPersistedProgress,
      boolean activeProgressPersisted,
      String jobId,
      String tableName,
      Throwable cause) {
    if (hadPersistedProgress || activeProgressPersisted) {
      return;
    }
    try {
      dumpProgress.delete(jobId, tableName);
    } catch (RuntimeException | Error rollbackFailure) {
      cause.addSuppressed(rollbackFailure);
    }
  }

  /**
   * Runs the window call and opens its reconciliation session. This is the only place that opens a
   * dump window, and nothing between the two reads the log: the session must see only events read
   * after the window call started (the {@link WindowReconciler} precondition). The only work in
   * between is in memory: recording the runtime's run id and the schema check of the selected
   * chunk, which decides the chunk the session buffers.
   */
  private OpenedWindow openWindow(
      String jobId,
      TableSchema schema,
      PrimaryKeyTuple resumeAfterPrimaryKey,
      PrimaryKeyTuple requestUpperBoundPrimaryKey,
      int chunkSize) {
    WatermarkWindowResult<Optional<Chunk>> windowResult =
        executeSql(
            () ->
                runtime.executeChunkReadInWatermarkWindow(
                    schema.tableId(),
                    chunkReader,
                    (reader, window) ->
                        reader.nextTableChunk(
                            jobId,
                            schema,
                            resumeAfterPrimaryKey,
                            requestUpperBoundPrimaryKey,
                            chunkSize)),
            "coordinate next table chunk within watermark window");
    String windowRunId = runtime.currentRunId();
    Optional<Chunk> chunk = windowResult.value().map(selected -> acceptCompatibleChunk(schema, selected));
    WindowReconciler.ReconciliationSession session =
        windowReconciler.openSession(
            chunk.orElseGet(() -> Chunk.drainOnly(jobId, schema)), windowResult.window(), windowRunId);
    return new OpenedWindow(windowResult.window(), chunk, windowRunId, session);
  }

  private DumpWindowBatch<TX> readUntilChunkComplete(
      DumpTableProgress activeProgress,
      Chunk chunk,
      OpenedWindow opened,
      WindowLogConsumer<TX> logConsumer) {
    WindowTransactionWaiter.ReconciledWindow<TX> reconciled =
        transactionWaiter.reconcileUntilHigh(
            chunk.jobId(), chunk.schema().tableId(), opened.runId(), opened.session(), logConsumer);
    return new DumpWindowBatch<>(
        activeProgress,
        chunk,
        opened.window(),
        reconciled.finalBatchEvents(),
        reconciled.checkpointTransaction());
  }

  /**
   * Drives a {@link WindowReconciler.ReconciliationSession} across an empty-chunk drain window.
   * The session handles LW/HW state transitions via the reconciler's strict state machine and
   * forwards every non-watermark log event read before the HW through {@code logConsumer}, so
   * nothing is lost when the chunk SELECT returned zero rows.
   */
  private DumpWindowDrainBatch<TX> readUntilDrainComplete(
      String jobId, TableSchema schema, OpenedWindow opened, WindowLogConsumer<TX> logConsumer) {
    WindowTransactionWaiter.ReconciledWindow<TX> reconciled =
        transactionWaiter.reconcileUntilHigh(
            jobId, schema.tableId(), opened.runId(), opened.session(), logConsumer);
    return new DumpWindowDrainBatch<>(
        jobId,
        schema.tableId(),
        opened.window(),
        reconciled.finalBatchEvents(),
        reconciled.checkpointTransaction());
  }

  private DumpTableProgress reconcileProgressSchema(
      DumpTableProgress progress, TableSchema currentSchema) {
    Objects.requireNonNull(progress, "progress");
    Objects.requireNonNull(currentSchema, "currentSchema");
    try {
      progress.requireCompatibleSchema(currentSchema);
      return progress;
    } catch (SchemaDriftException incompatibleProgress) {
      Optional<TableSchema> contractSchema =
          schemas.loadContractSchema(currentSchema.tableId().displayName());
      if (contractSchema.isEmpty()) {
        throw incompatibleProgress;
      }
      TableSchema reconciled =
          schemaPolicyEngine.reconcileStrict(
              contractSchema.orElseThrow(), currentSchema, "dump progress recovery");
      DumpTableProgress acceptedProgress = progress.withAcceptedSchema(reconciled);
      dumpProgress.save(acceptedProgress);
      return acceptedProgress;
    }
  }

  private Chunk acceptCompatibleChunk(TableSchema currentSchema, Chunk chunk) {
    Objects.requireNonNull(currentSchema, "currentSchema");
    Objects.requireNonNull(chunk, "chunk");
    TableSchema reconciled =
        schemaPolicyEngine.reconcileStrict(currentSchema, chunk.schema(), "dump chunk read");
    return chunk.schema().equals(reconciled) ? chunk : chunk.withSchema(reconciled);
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private static boolean hasReachedRequestUpperBound(
      DumpTableProgress progress, TableSchema schema) {
    if (progress.requestUpperBoundPrimaryKeyTuple() == null) {
      return true;
    }
    if (progress.lastCompletedPrimaryKeyTuple() == null) {
      return false;
    }
    if (progress
        .lastCompletedPrimaryKeyTuple()
        .equals(progress.requestUpperBoundPrimaryKeyTuple())) {
      return true;
    }
    return schema.canComparePrimaryKeyOrderInMemory()
        && schema.comparePrimaryKeyTuples(
                progress.lastCompletedPrimaryKeyTuple(),
                progress.requestUpperBoundPrimaryKeyTuple())
            > 0;
  }

  private record LoadedDumpProgress(DumpTableProgress progress, boolean persisted) {}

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
      throw ex; // typed runtime exceptions pass through unwrapped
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
        adapterLabel + " failed to " + label + " during dump window coordination", cause);
  }
}
