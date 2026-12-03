package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.api.SourceVisibilityPendingException;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.schema.FullDumpRequiredSignal;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.SchemaDriftException;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.api.DumpRequestRepository;
import io.github.aandreakis.dblog.state.api.SchemaStateRepository;
import io.github.aandreakis.dblog.tap.Tap;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Schedules pending dump and repair requests one window at a time.
 *
 * <h2>Retry after "not visible yet"</h2>
 *
 * <p>A source can refuse a dump or repair read with {@link SourceVisibilityPendingException} when
 * transactions the runtime already processed from the log are not yet visible to new reads (a
 * PostgreSQL primary makes a commit visible only after it is in the log). The refusal changes
 * nothing: no rows were read, no window completed, and the request keeps its state. The
 * coordinator then defers every window-opening call (TABLE chunks, PRIMARY_KEYS repairs,
 * ALL_TABLES chunks) until a retry time: 1 s after the first refusal, doubling up to 30 s while
 * refusals continue, and back to 1 s after the next window completes. Request transitions that
 * open no window (failing a request whose table is gone, primary-key shape checks, completion)
 * still run while window calls are deferred.
 */
public final class RuntimeStateDumpRequestCoordinator<TX extends SourceTransaction<?>>
    implements DumpRequestCoordinator<TX> {
  public static final int DEFAULT_MAX_CONSECUTIVE_WINDOW_TIMEOUTS = 5;

  private static final Logger log = LoggerFactory.getLogger(RuntimeStateDumpRequestCoordinator.class);
  private static final long INITIAL_VISIBILITY_RETRY_DELAY_NANOS = Duration.ofSeconds(1).toNanos();
  private static final long MAX_VISIBILITY_RETRY_DELAY_NANOS = Duration.ofSeconds(30).toNanos();
  private static final long VISIBILITY_LOG_INTERVAL_NANOS = Duration.ofSeconds(30).toNanos();

  private final String adapterLabel;
  private final String sourceId;
  private final DumpRequestRepository dumpRequests;
  private final SchemaStateRepository schemas;
  private final DumpWindowCoordinator<TX> dumpWindowCoordinator;
  private final TargetedRepairCoordinator<TX> targetedRepairCoordinator;
  private final Supplier<List<TableSchema>> capturedSchemasSupplier;
  private final int chunkSize;
  private final Tap tap;
  private final int maxConsecutiveWindowTimeouts;
  private final LongSupplier nanoClock;

  private long visibilityRetryDelayNanos = INITIAL_VISIBILITY_RETRY_DELAY_NANOS;
  private boolean visibilityRetryScheduled;
  private long visibilityRetryAtNanos;
  private boolean visibilityPendingLogged;
  private long visibilityPendingLoggedAtNanos;

  private int consecutiveWindowTimeouts;
  private String timeoutStreakRequestId;
  private boolean windowTimeoutRetryScheduled;
  private long windowTimeoutRetryAtNanos;
  private long windowTimeoutRetryDelayNanos;

  public RuntimeStateDumpRequestCoordinator(
      String adapterLabel,
      String sourceId,
      DumpRequestRepository dumpRequests,
      SchemaStateRepository schemas,
      DumpWindowCoordinator<TX> dumpWindowCoordinator,
      TargetedRepairCoordinator<TX> targetedRepairCoordinator,
      Supplier<List<TableSchema>> capturedSchemasSupplier,
      int chunkSize,
      Tap tap) {
    this(
        adapterLabel,
        sourceId,
        dumpRequests,
        schemas,
        dumpWindowCoordinator,
        targetedRepairCoordinator,
        capturedSchemasSupplier,
        chunkSize,
        tap,
        DEFAULT_MAX_CONSECUTIVE_WINDOW_TIMEOUTS,
        System::nanoTime);
  }

  public RuntimeStateDumpRequestCoordinator(
      String adapterLabel,
      String sourceId,
      DumpRequestRepository dumpRequests,
      SchemaStateRepository schemas,
      DumpWindowCoordinator<TX> dumpWindowCoordinator,
      TargetedRepairCoordinator<TX> targetedRepairCoordinator,
      Supplier<List<TableSchema>> capturedSchemasSupplier,
      int chunkSize,
      Tap tap,
      int maxConsecutiveWindowTimeouts) {
    this(
        adapterLabel,
        sourceId,
        dumpRequests,
        schemas,
        dumpWindowCoordinator,
        targetedRepairCoordinator,
        capturedSchemasSupplier,
        chunkSize,
        tap,
        maxConsecutiveWindowTimeouts,
        System::nanoTime);
  }

  /**
   * @param nanoClock monotonic nanosecond clock for retry deferrals (tests inject one)
   */
  public RuntimeStateDumpRequestCoordinator(
      String adapterLabel,
      String sourceId,
      DumpRequestRepository dumpRequests,
      SchemaStateRepository schemas,
      DumpWindowCoordinator<TX> dumpWindowCoordinator,
      TargetedRepairCoordinator<TX> targetedRepairCoordinator,
      Supplier<List<TableSchema>> capturedSchemasSupplier,
      int chunkSize,
      Tap tap,
      LongSupplier nanoClock) {
    this(
        adapterLabel,
        sourceId,
        dumpRequests,
        schemas,
        dumpWindowCoordinator,
        targetedRepairCoordinator,
        capturedSchemasSupplier,
        chunkSize,
        tap,
        DEFAULT_MAX_CONSECUTIVE_WINDOW_TIMEOUTS,
        nanoClock);
  }

  public RuntimeStateDumpRequestCoordinator(
      String adapterLabel,
      String sourceId,
      DumpRequestRepository dumpRequests,
      SchemaStateRepository schemas,
      DumpWindowCoordinator<TX> dumpWindowCoordinator,
      TargetedRepairCoordinator<TX> targetedRepairCoordinator,
      Supplier<List<TableSchema>> capturedSchemasSupplier,
      int chunkSize,
      Tap tap,
      int maxConsecutiveWindowTimeouts,
      LongSupplier nanoClock) {
    this.adapterLabel = requireNonBlank(adapterLabel, "adapterLabel");
    this.sourceId = requireNonBlank(sourceId, "sourceId");
    this.dumpRequests = Objects.requireNonNull(dumpRequests, "dumpRequests");
    this.schemas = Objects.requireNonNull(schemas, "schemas");
    this.dumpWindowCoordinator =
        Objects.requireNonNull(dumpWindowCoordinator, "dumpWindowCoordinator");
    this.targetedRepairCoordinator =
        Objects.requireNonNull(targetedRepairCoordinator, "targetedRepairCoordinator");
    this.capturedSchemasSupplier =
        Objects.requireNonNull(capturedSchemasSupplier, "capturedSchemasSupplier");
    if (chunkSize <= 0) {
      throw new IllegalArgumentException("chunkSize must be > 0");
    }
    if (maxConsecutiveWindowTimeouts < 0) {
      throw new IllegalArgumentException("maxConsecutiveWindowTimeouts must be >= 0");
    }
    this.chunkSize = chunkSize;
    this.tap = Objects.requireNonNull(tap, "tap");
    this.maxConsecutiveWindowTimeouts = maxConsecutiveWindowTimeouts;
    this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
  }

  public int maxConsecutiveWindowTimeouts() {
    return maxConsecutiveWindowTimeouts;
  }

  @Override
  public Optional<ScheduledRequestBatch<TX>> coordinateNextBatch() {
    return coordinateNextBatchInternal(null);
  }

  @Override
  public Optional<ScheduledRequestBatch<TX>> coordinateNextBatch(
      WindowLogConsumer<TX> logConsumer) {
    return coordinateNextBatchInternal(Objects.requireNonNull(logConsumer, "logConsumer"));
  }

  private Optional<ScheduledRequestBatch<TX>> coordinateNextBatchInternal(
      WindowLogConsumer<TX> suppliedConsumer) {
    WindowLogConsumer<TX> sharedGuardedConsumer =
        suppliedConsumer == null
            ? null
            : suppliedConsumer instanceof WindowLogConsumer.Buffering<TX>
                ? suppliedConsumer
                : (requestId, activeTableId, transaction, logEvents) -> {
                  try {
                    suppliedConsumer.onInWindowLogTransaction(
                        requestId, activeTableId, transaction, logEvents);
                  } catch (RuntimeException failure) {
                    throw new WindowLogConsumerFailureException(failure);
                  }
                };
    List<TableSchema> orderedSchemas = List.copyOf(capturedSchemasSupplier.get());
    Map<TableId, TableSchema> schemasById = schemasById(orderedSchemas);

    try {
      for (DumpRequest request : dumpRequests.loadPending()) {
        // Fresh Buffering consumer per request iteration for no-arg callers so events from one
        // request attempt cannot leak into a subsequent request in the same poll cycle.
        WindowLogConsumer<TX> guardedConsumer =
            sharedGuardedConsumer != null
                ? sharedGuardedConsumer
                : new WindowLogConsumer.Buffering<>();
        Optional<DumpRequestStatus> status = dumpRequests.loadStatus(request.requestId());
        if (status.isPresent()) {
          DumpRequestState persistedState = status.orElseThrow().state();
          if (persistedState == DumpRequestState.COMPLETED
              || persistedState == DumpRequestState.FAILED) {
            continue;
          }
        }
        switch (request.scope()) {
          case TABLE -> {
            TableSchema schema = resolveTableSchema(request, schemasById);
            if (schema == null) {
              failRequestWarn(
                  request,
                  adapterLabel
                      + " dump request targets a table that is not present in the current capturedSchemas set: "
                      + (request.tableId() == null ? "<none>" : request.tableId().displayName()));
              continue;
            }
            if (!supportsCurrentDumpContract(schema)) {
              failRequestAndRequireFullDump(
                  request,
                  adapterLabel
                      + " cannot continue TABLE dump request because the current primary-key shape no longer supports dump ordering for "
                      + schema.tableId().displayName());
              continue;
            }
            if (windowCallsDeferred()) {
              continue;
            }
            if (status.isEmpty() || status.orElseThrow().state() != DumpRequestState.ACTIVE) {
              if (!saveRuntimeOwnedStatus(
                  request,
                  DumpRequestStatus.active(request),
                  previousState(status),
                  null,
                  true)) {
                continue;
              }
            }
            Optional<DumpWindowOutcome<TX>> outcome;
            try {
              outcome =
                  dumpWindowCoordinator.coordinateNextTableChunk(
                      request.requestId(), schema, chunkSize, guardedConsumer);
            } catch (SchemaDriftException schemaDrift) {
              tap.onChunkAborted();
              failRequestAndRequireFullDump(
                  request,
                  adapterLabel
                      + " detected schema drift while running TABLE dump request: "
                      + schemaDrift.getMessage());
              continue;
            } catch (SourceVisibilityPendingException visibilityPending) {
              return deferWindowCalls(request, visibilityPending);
            } catch (WindowWaitTimeoutException timeout) {
              handleWindowTimeout(
                  request, schema, dumpWindowCoordinator.transactionWaitTimeout(), timeout);
              continue;
            }
            if (outcome.isEmpty()) {
              resetVisibilityRetryBackoff();
              resetWindowTimeoutStreakIfMatches(request.requestId());
              saveRuntimeOwnedStatus(
                  request,
                  DumpRequestStatus.completed(request, List.of()),
                  DumpRequestState.ACTIVE,
                  null,
                  false);
              continue;
            }
            windowCompleted();
            return Optional.of(ScheduledRequestBatch.table(request, outcome.orElseThrow()));
          }
          case PRIMARY_KEYS -> {
            TableSchema schema = resolveTableSchema(request, schemasById);
            if (schema == null) {
              failRequestWarn(
                  request,
                  adapterLabel
                      + " dump request targets a table that is not present in the current capturedSchemas set: "
                      + (request.tableId() == null ? "<none>" : request.tableId().displayName()));
              continue;
            }
            if (!supportsCurrentDumpContract(schema)) {
              failRequestAndRequireFullDump(
                  request,
                  adapterLabel
                      + " cannot continue PRIMARY_KEYS request because the current primary-key shape no longer supports targeted repair for "
                      + schema.tableId().displayName());
              continue;
            }
            try {
              validatePrimaryKeyRequestTuples(request, schema);
            } catch (IllegalArgumentException invalidRequest) {
              failRequestWarn(
                  request,
                  adapterLabel
                      + " PRIMARY_KEYS request contains invalid primary-key literal input for "
                      + schema.tableId().displayName()
                      + ": "
                      + invalidRequest.getMessage());
              continue;
            }
            if (windowCallsDeferred()) {
              continue;
            }
            Optional<ScheduledRequestBatch<TX>> batch;
            try {
              batch = coordinatePrimaryKeyRequest(request, status, schema, guardedConsumer);
            } catch (SchemaDriftException schemaDrift) {
              tap.onChunkAborted();
              failRequestAndRequireFullDump(
                  request,
                  adapterLabel
                      + " detected schema drift while running PRIMARY_KEYS request: "
                      + schemaDrift.getMessage());
              continue;
            } catch (SourceVisibilityPendingException visibilityPending) {
              return deferWindowCalls(request, visibilityPending);
            } catch (WindowWaitTimeoutException timeout) {
              handleWindowTimeout(
                  request, schema, targetedRepairCoordinator.transactionWaitTimeout(), timeout);
              continue;
            }
            if (batch.isPresent()) {
              windowCompleted();
              return batch;
            }
          }
          case ALL_TABLES -> {
            Optional<ScheduledRequestBatch<TX>> batch;
            try {
              batch = coordinateAllTablesRequest(request, status, orderedSchemas, guardedConsumer);
            } catch (SchemaDriftException schemaDrift) {
              tap.onChunkAborted();
              failRequestAndRequireFullDump(
                  request,
                  adapterLabel
                      + " detected schema drift while running ALL_TABLES request: "
                      + schemaDrift.getMessage());
              continue;
            } catch (SourceVisibilityPendingException visibilityPending) {
              return deferWindowCalls(request, visibilityPending);
            }
            if (batch.isPresent()) {
              windowCompleted();
              return batch;
            }
          }
        }
      }
      return Optional.empty();
    } catch (WindowLogConsumerFailureException consumerFailure) {
      throw consumerFailure.unwrap();
    }
  }

  @Override
  public void acknowledgeCompletedBatch(ScheduledRequestBatch<TX> batch) {
    Objects.requireNonNull(batch, "batch");
    if (batch.request().scope() == DumpScope.TABLE
        || batch.request().scope() == DumpScope.ALL_TABLES) {
      dumpWindowCoordinator.acknowledgeCompletedBatch(batch.tableOutcome());
      if (batch.finalRequestBatch()) {
        saveRuntimeOwnedStatus(
            batch.request(),
            DumpRequestStatus.completed(batch.request(), List.of()),
            DumpRequestState.ACTIVE,
            null,
            false);
      }
      return;
    }
    if (batch.request().scope() == DumpScope.PRIMARY_KEYS) {
      targetedRepairCoordinator.acknowledge(batch.targetedOutcome());
      saveRuntimeOwnedStatus(
          batch.request(),
          DumpRequestStatus.completed(batch.request(), batch.missingPrimaryKeyTuples()),
          DumpRequestState.ACTIVE,
          null,
          false);
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported scheduled request scope for acknowledgement: " + batch.request().scope());
  }

  @Override
  public int pendingRequestCount() {
    return dumpRequests.countPending();
  }

  private static void validatePrimaryKeyRequestTuples(DumpRequest request, TableSchema schema) {
    List<String> expectedColumns = schema.primaryKeyColumns();
    for (PrimaryKeyTuple tuple : request.primaryKeyTuples()) {
      if (!expectedColumns.equals(tuple.columnNames())) {
        throw new IllegalArgumentException(
            "requested primary-key columns "
                + tuple.columnNames()
                + " do not match schema primary-key columns "
                + expectedColumns);
      }
      schema.primaryKeyTupleFromLiteral(tuple.literal());
    }
  }

  private Optional<ScheduledRequestBatch<TX>> coordinatePrimaryKeyRequest(
      DumpRequest request,
      Optional<DumpRequestStatus> status,
      TableSchema schema,
      WindowLogConsumer<TX> logConsumer) {
    if (windowCallsDeferred()) {
      return Optional.empty();
    }
    DumpRequestStatus activeStatus =
        status.filter(saved -> saved.state() == DumpRequestState.ACTIVE).orElse(null);
    if (activeStatus == null) {
      if (!saveRuntimeOwnedStatus(
          request,
          DumpRequestStatus.active(request),
          previousState(status),
          null,
          true)) {
        return Optional.empty();
      }
    }
    return coordinateFreshPrimaryKeyRequest(request, schema, logConsumer);
  }

  private Optional<ScheduledRequestBatch<TX>> coordinateFreshPrimaryKeyRequest(
      DumpRequest request, TableSchema schema, WindowLogConsumer<TX> logConsumer) {
    TargetedRepairResult<TX> result =
        targetedRepairCoordinator.coordinate(request, schema, logConsumer);
    if (result.outcome().isEmpty()) {
      resetVisibilityRetryBackoff();
      resetWindowTimeoutStreakIfMatches(request.requestId());
      saveRuntimeOwnedStatus(
          request,
          DumpRequestStatus.completed(request, result.missingPrimaryKeyTuples()),
          DumpRequestState.ACTIVE,
          null,
          false);
      return Optional.empty();
    }

    TargetedRepairOutcome<TX> outcome = result.outcome().orElseThrow();
    // The save-status call here re-confirms ACTIVE over ACTIVE, no state transition, so no
    // request.transition event is emitted (saveRuntimeOwnedStatus filters on previous != current).
    if (!saveRuntimeOwnedStatus(
        request,
        DumpRequestStatus.active(request),
        DumpRequestState.ACTIVE,
        null,
        false)) {
      tap.onChunkAborted();
      return Optional.empty();
    }
    return Optional.of(ScheduledRequestBatch.targetedRepair(request, outcome));
  }

  private Optional<ScheduledRequestBatch<TX>> coordinateAllTablesRequest(
      DumpRequest request,
      Optional<DumpRequestStatus> status,
      List<TableSchema> capturedSchemas,
      WindowLogConsumer<TX> logConsumer) {
    if (capturedSchemas.isEmpty()) {
      if (status.isEmpty() || status.orElseThrow().state() != DumpRequestState.ACTIVE) {
        if (!saveRuntimeOwnedStatus(
            request,
            DumpRequestStatus.active(request),
            previousState(status),
            null,
            true)) {
          return Optional.empty();
        }
      }
      resetWindowTimeoutStreakIfMatches(request.requestId());
      saveRuntimeOwnedStatus(
          request,
          DumpRequestStatus.completed(request, List.of()),
          DumpRequestState.ACTIVE,
          null,
          false);
      return Optional.empty();
    }

    for (TableSchema schema : capturedSchemas) {
      if (!supportsCurrentDumpContract(schema)) {
        failRequestAndRequireFullDump(
            request,
            adapterLabel
                + " cannot continue ALL_TABLES request because the current primary-key shape no longer supports dump ordering for "
                + schema.tableId().displayName());
        return Optional.empty();
      }
    }

    if (windowCallsDeferred()) {
      return Optional.empty();
    }

    if (status.isEmpty() || status.orElseThrow().state() != DumpRequestState.ACTIVE) {
      if (!saveRuntimeOwnedStatus(
          request,
          DumpRequestStatus.active(request),
          previousState(status),
          null,
          true)) {
        return Optional.empty();
      }
    }

    for (int index = 0; index < capturedSchemas.size(); index++) {
      TableSchema schema = capturedSchemas.get(index);
      Optional<DumpWindowOutcome<TX>> outcome;
      try {
        outcome =
            dumpWindowCoordinator.coordinateNextTableChunk(
                request.requestId(), schema, chunkSize, logConsumer);
      } catch (WindowWaitTimeoutException timeout) {
        handleWindowTimeout(
            request, schema, dumpWindowCoordinator.transactionWaitTimeout(), timeout);
        return Optional.empty();
      }
      if (outcome.isEmpty()) {
        continue;
      }

      // ALL_TABLES batches never carry finalRequestBatch=true. Eagerly proving "no later table
      // has work" required one chunk-sized SELECT per unstarted later table at every table
      // transition (O(N^2) wasted SELECTs per dump). The natural completion path below marks
      // the request COMPLETED on the next coordinator poll once every table has hit its
      // persisted upper bound (a pure in-memory check). That poll happens within one idle
      // refresh tick (~250ms), and callers see the same COMPLETED status slightly later.
      return Optional.of(ScheduledRequestBatch.table(request, outcome.orElseThrow(), false));
    }

    resetVisibilityRetryBackoff();
    resetWindowTimeoutStreakIfMatches(request.requestId());
    saveRuntimeOwnedStatus(
        request,
        DumpRequestStatus.completed(request, List.of()),
        DumpRequestState.ACTIVE,
        null,
        false);
    return Optional.empty();
  }

  /**
   * True while window-opening calls wait for a retry deferral after either a visibility refusal or
   * a watermark-window timeout.
   */
  private boolean windowCallsDeferred() {
    long now = nanoClock.getAsLong();
    return (visibilityRetryScheduled && now - visibilityRetryAtNanos < 0L)
        || (windowTimeoutRetryScheduled && now - windowTimeoutRetryAtNanos < 0L);
  }

  private void handleWindowTimeout(
      DumpRequest request,
      TableSchema activeSchema,
      Duration coordinatorWaitTimeout,
      WindowWaitTimeoutException timeout) {
    if (!Objects.equals(timeoutStreakRequestId, request.requestId())) {
      timeoutStreakRequestId = request.requestId();
      consecutiveWindowTimeouts = 0;
      windowTimeoutRetryDelayNanos = initialWindowTimeoutDelayNanos(coordinatorWaitTimeout);
    }
    consecutiveWindowTimeouts++;

    if (maxConsecutiveWindowTimeouts == 0
        || consecutiveWindowTimeouts < maxConsecutiveWindowTimeouts) {
      long now = nanoClock.getAsLong();
      long delayNanos =
          windowTimeoutRetryDelayNanos > 0L
              ? windowTimeoutRetryDelayNanos
              : initialWindowTimeoutDelayNanos(coordinatorWaitTimeout);
      windowTimeoutRetryScheduled = true;
      windowTimeoutRetryAtNanos = now + delayNanos;
      windowTimeoutRetryDelayNanos =
          delayNanos >= MAX_VISIBILITY_RETRY_DELAY_NANOS / 2L
              ? MAX_VISIBILITY_RETRY_DELAY_NANOS
              : delayNanos * 2L;
      throw timeout;
    }

    int attempts = consecutiveWindowTimeouts;
    resetWindowTimeoutStreak();
    String reason = buildWindowTimeoutEscalationReason(request, activeSchema, timeout, attempts);
    String activeTableName =
        activeSchema != null ? activeSchema.tableId().displayName() : tableIdOrAllTables(request);
    tap.onChunkAborted();
    tap.onError(
        "WindowWaitTimeoutException",
        reason,
        Map.of(
            "request_id", request.requestId(),
            "scope", request.scope().name(),
            "table", activeTableName,
            "attempts", attempts,
            "timeout_kind", timeout.kind().name(),
            "low_watermark_received", timeout.lowWatermarkReceived()));
    if ((request.scope() == DumpScope.TABLE || request.scope() == DumpScope.ALL_TABLES)
        && activeSchema != null) {
      dumpWindowCoordinator.abortActiveChunk(request.requestId(), activeSchema);
    }
    failRequestWarn(request, DumpRequestState.ACTIVE, reason);
    if (!timeout.consumedLogEvents().isEmpty()) {
      throw timeout;
    }
  }

  private long initialWindowTimeoutDelayNanos(Duration coordinatorWaitTimeout) {
    if (coordinatorWaitTimeout == null
        || coordinatorWaitTimeout.isZero()
        || coordinatorWaitTimeout.isNegative()) {
      return INITIAL_VISIBILITY_RETRY_DELAY_NANOS;
    }
    long waitNanos;
    try {
      waitNanos = coordinatorWaitTimeout.toNanos();
    } catch (ArithmeticException overflow) {
      return INITIAL_VISIBILITY_RETRY_DELAY_NANOS;
    }
    return Math.min(INITIAL_VISIBILITY_RETRY_DELAY_NANOS, waitNanos);
  }

  private String buildWindowTimeoutEscalationReason(
      DumpRequest request,
      TableSchema activeSchema,
      WindowWaitTimeoutException timeout,
      int attempts) {
    String targetTable =
        activeSchema != null ? activeSchema.tableId().displayName() : tableIdOrAllTables(request);
    long elapsedMs = Math.max(0L, timeout.elapsed().toMillis());
    if (!timeout.lowWatermarkReceived()) {
      return adapterLabel
          + " failed "
          + request.scope()
          + " request for "
          + targetTable
          + " after "
          + attempts
          + " consecutive watermark-window timeouts without receiving the LOW watermark"
          + " (lastKind="
          + timeout.kind()
          + ", limit="
          + timeout.configuredLimit()
          + ", elapsed="
          + elapsedMs
          + "ms, transactionsObserved="
          + timeout.transactionsObserved()
          + ", lowWatermarkReceived=false)."
          + " Check that dblog_meta.watermarks is included in a USER_MANAGED PostgreSQL"
          + " publication (ALTER PUBLICATION <pub> ADD TABLE dblog_meta.watermarks) or not"
          + " excluded by MySQL binlog-do-db/binlog-ignore-db filters, or check for extreme"
          + " replication lag exceeding dblog.runtime.transaction-wait-timeout /"
          + " dblog.runtime.max-window-duration.";
    }
    return adapterLabel
        + " failed "
        + request.scope()
        + " request for "
        + targetTable
        + " after "
        + attempts
        + " consecutive watermark-window timeouts where the LOW watermark arrived"
        + " (dblog_meta.watermarks replication is active) but HIGH did not arrive in time"
        + " (lastKind="
        + timeout.kind()
        + ", limit="
        + timeout.configuredLimit()
        + ", elapsed="
        + elapsedMs
        + "ms, transactionsObserved="
        + timeout.transactionsObserved()
        + ", lowWatermarkReceived=true)."
        + " Inspect heavy or long-running source transactions or increase"
        + " dblog.runtime.max-window-duration (and dblog.runtime.transaction-wait-timeout if idle"
        + " decode pauses occurred).";
  }

  /**
   * Records the retry time after a visibility refusal and doubles the next delay (up to 30 s).
   * The request keeps its state; nothing was read and no window completed.
   */
  private Optional<ScheduledRequestBatch<TX>> deferWindowCalls(
      DumpRequest request, SourceVisibilityPendingException visibilityPending) {
    long now = nanoClock.getAsLong();
    long delayNanos = visibilityRetryDelayNanos;
    visibilityRetryScheduled = true;
    visibilityRetryAtNanos = now + delayNanos;
    visibilityRetryDelayNanos = Math.min(MAX_VISIBILITY_RETRY_DELAY_NANOS, delayNanos * 2);
    if (!visibilityPendingLogged
        || now - visibilityPendingLoggedAtNanos >= VISIBILITY_LOG_INTERVAL_NANOS) {
      visibilityPendingLogged = true;
      visibilityPendingLoggedAtNanos = now;
      log.warn(
          "dump and repair reads are waiting for processed source transactions to become visible;"
              + " retrying in {} ms requestId={} scope={} detail={}",
          Duration.ofNanos(delayNanos).toMillis(),
          request.requestId(),
          request.scope(),
          sanitizeForLog(visibilityPending.getMessage()));
    } else if (log.isDebugEnabled()) {
      log.debug(
          "dump and repair reads still waiting for source visibility; retrying in {} ms"
              + " requestId={} detail={}",
          Duration.ofNanos(delayNanos).toMillis(),
          request.requestId(),
          sanitizeForLog(visibilityPending.getMessage()));
    }
    return Optional.empty();
  }

  /** A window completed: window calls are no longer deferred and retry streaks reset. */
  private void windowCompleted() {
    resetVisibilityRetryBackoff();
    resetWindowTimeoutStreak();
  }

  private void resetVisibilityRetryBackoff() {
    visibilityRetryScheduled = false;
    visibilityRetryDelayNanos = INITIAL_VISIBILITY_RETRY_DELAY_NANOS;
  }

  private void resetWindowTimeoutStreak() {
    consecutiveWindowTimeouts = 0;
    timeoutStreakRequestId = null;
    windowTimeoutRetryScheduled = false;
    windowTimeoutRetryDelayNanos = 0L;
  }

  private void resetWindowTimeoutStreakIfMatches(String requestId) {
    if (Objects.equals(timeoutStreakRequestId, requestId)) {
      resetWindowTimeoutStreak();
    }
  }

  private void failRequestWarn(DumpRequest request, String reason) {
    failRequest(request, null, reason, true);
  }

  private void failRequestWarn(
      DumpRequest request, DumpRequestState previousState, String reason) {
    failRequest(request, previousState, reason, true);
  }

  private void failRequest(
      DumpRequest request, DumpRequestState previousState, String reason, boolean warnOnly) {
    resetWindowTimeoutStreakIfMatches(request.requestId());
    boolean saved =
        saveRuntimeOwnedStatus(
            request,
            DumpRequestStatus.failed(request, reason),
            previousState,
            reason,
            true);
    if (!saved) {
      return;
    }
    String sanitizedReason = sanitizeForLog(reason);
    String tableIdForLog = tableIdOrAllTables(request);
    if (warnOnly) {
      log.warn(
          "dump request failed requestId={} scope={} tableId={} reason={}",
          request.requestId(),
          request.scope(),
          tableIdForLog,
          sanitizedReason);
    } else {
      log.error(
          "dump request failed and requires a full dump requestId={} scope={} tableId={} reason={}",
          request.requestId(),
          request.scope(),
          tableIdForLog,
          sanitizedReason);
    }
  }

  private void failRequestAndRequireFullDump(DumpRequest request, String reason) {
    failRequest(request, null, reason, false);
    schemas.saveFullDumpRequiredSignal(
        new FullDumpRequiredSignal(sourceId, request.tableId(), reason, Instant.now()));
  }

  private static String tableIdOrAllTables(DumpRequest request) {
    return request.tableId() == null ? "<all-tables>" : request.tableId().displayName();
  }

  /**
   * Strips CR/LF from strings we interpolate into log lines. Our callers build {@code reason}
   * from adapter-supplied labels and exception messages; neither is attacker-controlled, but
   * sanitizing keeps log records on a single line even if an upstream source slips a newline
   * into an error.
   */
  private static String sanitizeForLog(String value) {
    if (value == null) {
      return "<none>";
    }
    return value.replace('\n', ' ').replace('\r', ' ');
  }

  private static boolean supportsCurrentDumpContract(TableSchema schema) {
    return schema.supportsDumpPrimaryKeyContract();
  }

  /**
   * Persists {@code newStatus} iff the currently-stored state is {@code ACTIVE} (or missing when
   * {@code allowMissing=true}), and emits a {@code request.transition} tap event when the save
   * succeeds AND the state actually changed. Same-state idempotent refreshes do not emit.
   */
  private boolean saveRuntimeOwnedStatus(
      DumpRequest request,
      DumpRequestStatus newStatus,
      DumpRequestState previous,
      String reason,
      boolean allowMissing) {
    boolean saved =
        dumpRequests.saveStatusIfCurrentStateIn(
            newStatus, allowMissing, DumpRequestState.ACTIVE);
    if (saved && previous != newStatus.state()) {
      tap.onRequestTransition(
          request.requestId(),
          request.scope(),
          request.tableId(),
          previous,
          newStatus.state(),
          reason);
    }
    if (saved && newStatus.state() == DumpRequestState.COMPLETED) {
      // Bound state-store growth: a fresh COMPLETED supersedes its prior
      // terminal-state entries for the same scope/table. Failed requests stay
      // visible for forensics until a same-scope same-table COMPLETED replaces
      // them. See DumpRequestRepository#pruneSupersededTerminalRequests.
      dumpRequests.pruneSupersededTerminalRequests(request);
    }
    return saved;
  }

  private static DumpRequestState previousState(Optional<DumpRequestStatus> status) {
    return status.map(DumpRequestStatus::state).orElse(null);
  }

  private static Map<TableId, TableSchema> schemasById(
      List<TableSchema> capturedSchemas) {
    Map<TableId, TableSchema> byId = new LinkedHashMap<>();
    for (TableSchema schema : capturedSchemas) {
      Objects.requireNonNull(schema, "capturedSchemas element");
      TableSchema previous = byId.put(schema.tableId(), schema);
      if (previous != null) {
        throw new IllegalArgumentException(
            "capturedSchemas must not contain duplicate tables: "
                + schema.tableId().displayName());
      }
    }
    return Map.copyOf(byId);
  }

  private static TableSchema resolveTableSchema(
      DumpRequest request, Map<TableId, TableSchema> schemasById) {
    return schemasById.get(request.tableId());
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  /**
   * Internal sentinel used to propagate mid-window {@link WindowLogConsumer} failures past all
   * request-coordination {@code catch} blocks while still allowing window coordinators to run
   * chunk-abort and local-progress rollback cleanup.
   */
  private static final class WindowLogConsumerFailureException extends RuntimeException {
    private final RuntimeException original;

    private WindowLogConsumerFailureException(RuntimeException original) {
      super(original.getMessage(), original, true, false);
      this.original = original;
    }

    private RuntimeException unwrap() {
      for (Throwable suppressed : getSuppressed()) {
        original.addSuppressed(suppressed);
      }
      return original;
    }
  }
}
