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
  private final String transactionLabel;
  private final WatermarkWindowRuntime<TX> runtime;
  private final DumpProgressRepository dumpProgress;
  private final SchemaStateRepository schemas;
  private final SourceChunkReader chunkReader;
  private final WindowReconciler windowReconciler;
  private final SchemaPolicyEngine schemaPolicyEngine;
  private final Duration transactionWaitTimeout;
  private final Duration pollInterval;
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
    this.adapterLabel = requireNonBlank(adapterLabel, "adapterLabel");
    this.transactionLabel = requireNonBlank(transactionLabel, "transactionLabel");
    this.runtime = Objects.requireNonNull(runtime, "runtime");
    this.dumpProgress = Objects.requireNonNull(dumpProgress, "dumpProgress");
    this.schemas = Objects.requireNonNull(schemas, "schemas");
    this.chunkReader = Objects.requireNonNull(chunkReader, "chunkReader");
    this.windowReconciler = Objects.requireNonNull(windowReconciler, "windowReconciler");
    this.schemaPolicyEngine = new SchemaPolicyEngine();
    this.transactionWaitTimeout = positiveDuration(transactionWaitTimeout, "transactionWaitTimeout");
    this.pollInterval = positiveDuration(pollInterval, "pollInterval");
    this.tap = Objects.requireNonNull(tap, "tap");
  }

  @Override
  public Optional<DumpWindowOutcome<TX>> coordinateNextTableChunk(
      String jobId, TableSchema schema, int chunkSize) {
    requireNonBlank(jobId, "jobId");
    Objects.requireNonNull(schema, "schema");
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
      OpenedWindow opened =
          openWindow(jobId, schema, resumeAfterPrimaryKey, requestUpperBoundPrimaryKey, chunkSize);
      if (opened.chunk().isEmpty()) {
        return Optional.of(readUntilDrainComplete(jobId, schema, opened));
      }

      Chunk chunk = opened.chunk().orElseThrow();
      runtime.updateCapturedSchema(chunk.schema());
      progress = progress.withAcceptedSchema(chunk.schema());
      DumpTableProgress activeProgress = progress.beginChunk(chunk, opened.window());
      dumpProgress.save(activeProgress);
      activeProgressPersisted = true;
      tap.onChunkSelected(jobId, chunk);
      return Optional.of(readUntilChunkComplete(activeProgress, chunk, opened));
    } catch (RuntimeException ex) {
      rollbackFreshProgressIfNeeded(
          loaded.persisted(),
          activeProgressPersisted,
          jobId,
          schema.tableId().displayName(),
          ex);
      throw ex;
    }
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
    } catch (RuntimeException ex) {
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
      dumpProgress.save(batch.activeProgress().completeChunk(batch.chunk()));
      executeSql(
          () -> {
            runtime.acknowledge(batch.checkpointTransaction());
            return null;
          },
          "acknowledge completed dump window batch");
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
    } catch (RuntimeException rollbackFailure) {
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
      DumpTableProgress activeProgress, Chunk chunk, OpenedWindow opened) {
    WindowReconciler.ReconciliationSession reconciliationSession = opened.session();
    while (true) {
      TX transaction = awaitTransaction(opened.runId());
      reconciliationSession.apply(transaction.events());
      if (reconciliationSession.chunkCompleted()) {
        return new DumpWindowBatch<>(
            activeProgress,
            chunk,
            opened.window(),
            reconciliationSession.emittedEvents(),
            transaction);
      }
    }
  }

  /**
   * Drives a {@link WindowReconciler.ReconciliationSession} across an empty-chunk drain window.
   * The session handles LW/HW state transitions via the reconciler's strict state machine and
   * collects every non-watermark log event read before the HW, so nothing is lost when the chunk
   * SELECT returned zero rows.
   */
  private DumpWindowDrainBatch<TX> readUntilDrainComplete(
      String jobId, TableSchema schema, OpenedWindow opened) {
    WindowReconciler.ReconciliationSession session = opened.session();
    while (true) {
      TX transaction = awaitTransaction(opened.runId());
      session.apply(transaction.events());
      if (session.chunkCompleted()) {
        return new DumpWindowDrainBatch<>(
            jobId, schema.tableId(), opened.window(), session.emittedEvents(), transaction);
      }
    }
  }

  /**
   * Fails the open window when the runtime was reopened after the window call returned (for
   * example by the source retry path after a lost connection). A reopened runtime has a new run
   * id, drops the old run's watermarks and restarts the log from the last checkpoint, so the
   * window's high watermark would never arrive. The failure is retryable: dump progress restarts
   * from the last completed boundary and a repair reruns.
   * It runs only before a read, never between a read and applying its transaction, so it
   * discards nothing: the transactions the abandoned window applied are replayed by the
   * reopened runtime from the last checkpoint.
   */
  private void requireWindowRun(String windowRunId) {
    if (!Objects.equals(windowRunId, runtime.currentRunId())) {
      throw new CoreRequestExecutionException(
          adapterLabel + " runtime reopened during an open window; the window will be retried");
    }
  }

  /**
   * Waits for the next committed transaction of the window's run. Before every read it checks that
   * the runtime was not reopened since the window started: a read that reopens the runtime returns
   * an empty poll (see {@code RetryingWatermarkWindowRuntime}), so the window aborts before it
   * consumes anything from the reopened runtime, whose log restarts at the last checkpoint and
   * must reach the next reader intact. It checks again after an empty poll, so a reopen aborts the
   * window right away, also when the reconnect outlasted the wait deadline.
   */
  private TX awaitTransaction(String windowRunId) {
    long deadline = System.nanoTime() + transactionWaitTimeout.toNanos();
    while (System.nanoTime() < deadline) {
      requireWindowRun(windowRunId);
      try {
        Optional<TX> transaction = runtime.readPendingTransaction();
        if (transaction.isPresent()) {
          return transaction.orElseThrow();
        }
      } catch (RuntimeException ex) {
        throw ex;
      } catch (Exception ex) {
        throw executionFailure("await " + transactionLabel, ex);
      }
      // Also after an empty poll: a reopen that outlasted the wait deadline still aborts the
      // window as retryable instead of ending in the timeout.
      requireWindowRun(windowRunId);
      sleepPollInterval();
    }
    throw new IllegalStateException(
        "Timed out waiting for a committed "
            + transactionLabel
            + " while coordinating a dump window");
  }

  private void sleepPollInterval() {
    try {
      Thread.sleep(pollInterval.toMillis());
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Interrupted while waiting for "
              + transactionLabel
              + "s during dump/window coordination",
          ex);
    }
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

  private static Duration positiveDuration(Duration duration, String name) {
    Objects.requireNonNull(duration, name);
    if (duration.isZero() || duration.isNegative()) {
      throw new IllegalArgumentException(name + " must be > 0");
    }
    return duration;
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

  private CoreRequestExecutionException executionFailure(String label, Exception cause) {
    return new CoreRequestExecutionException(
        adapterLabel + " failed to " + label + " during dump window coordination", cause);
  }
}
