package io.github.aandreakis.dblog.runtime.loop;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.request.CoreRequestExecutionException;
import io.github.aandreakis.dblog.core.request.DumpRequestCoordinator;
import io.github.aandreakis.dblog.core.request.ScheduledRequestBatch;
import io.github.aandreakis.dblog.runtime.host.RuntimeFailureClassifier;
import io.github.aandreakis.dblog.runtime.host.RuntimeFailureDisposition;
import io.github.aandreakis.dblog.runtime.observer.RuntimeLoopObserver;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Runtime loop that interleaves operator request batches with live streaming. Two entry points:
 * {@link #processPendingRequests} drains the queue and returns; {@link #runUntilStopped} runs
 * until {@link #requestStop} is called (cooperative — current batch finishes first). Each is
 * single-threaded.
 *
 * <p>Unless a stop is requested, {@link #processPendingRequests} returns only after the
 * coordinator reported no pending request in a read made after the last request it served
 * completed. A request submitted while the drain serves another one is therefore drained too,
 * and the observer is not told a count of zero while such a request is queued. A request
 * submitted after that last read belongs to the next call.
 */
public final class RuntimeRequestPump<TX extends SourceTransaction<?>> {
  private static final Logger log = LoggerFactory.getLogger(RuntimeRequestPump.class);
  private static final Duration DEFAULT_PENDING_REQUEST_COUNT_REFRESH_INTERVAL =
      Duration.ofMillis(250);
  private static final long RETRIED_FAILURE_LOG_INTERVAL_NANOS = Duration.ofSeconds(30).toNanos();

  private final RuntimeStreamingPump<TX> streamingPump;
  private final RuntimeLoopObserver<TX> observer;
  private final Duration pendingRequestCountRefreshInterval;
  private final AtomicBoolean stopRequested;
  private long retriedFailuresSinceLog;
  private long retriedFailureLoggedAtNanos;
  private boolean retriedFailureLogged;

  public RuntimeRequestPump(RuntimeStreamingPump<TX> streamingPump) {
    this(
        streamingPump,
        RuntimeLoopObserver.noop(),
        DEFAULT_PENDING_REQUEST_COUNT_REFRESH_INTERVAL,
        new AtomicBoolean(false));
  }

  public RuntimeRequestPump(
      RuntimeStreamingPump<TX> streamingPump,
      RuntimeLoopObserver<TX> observer,
      Duration pendingRequestCountRefreshInterval,
      AtomicBoolean stopRequested) {
    this.streamingPump = Objects.requireNonNull(streamingPump, "streamingPump");
    this.observer = Objects.requireNonNull(observer, "observer");
    this.pendingRequestCountRefreshInterval =
        requirePositive(
            pendingRequestCountRefreshInterval == null
                ? DEFAULT_PENDING_REQUEST_COUNT_REFRESH_INTERVAL
                : pendingRequestCountRefreshInterval,
            "pendingRequestCountRefreshInterval");
    this.stopRequested = Objects.requireNonNull(stopRequested, "stopRequested");
  }

  public void processPendingRequests(
      DumpRequestCoordinator<TX> coordinator, Duration idleDrainTimeout) throws Exception {
    processPendingRequests(coordinator, idleDrainTimeout, RequestBatchHook.noop());
  }

  public void processPendingRequests(
      DumpRequestCoordinator<TX> coordinator,
      Duration idleDrainTimeout,
      RequestBatchHook<TX> batchHook)
      throws Exception {
    Objects.requireNonNull(coordinator, "coordinator");
    requirePositive(idleDrainTimeout, "idleDrainTimeout");
    RequestBatchHook<TX> effectiveHook =
        batchHook == null ? RequestBatchHook.noop() : batchHook;
    PendingRequestCountTracker<TX> pendingRequestCountTracker =
        new PendingRequestCountTracker<>(
            coordinator, observer, pendingRequestCountRefreshInterval);
    pendingRequestCountTracker.refreshNow();

    while (!isStopRequested()) {
      if (pendingRequestCountTracker.confirmedNoPendingRequests()) {
        break;
      }
      streamingPump.emitHeartbeatIfDue(java.time.Instant.now());
      pendingRequestCountTracker.refreshIfDue();
      if (pendingRequestCountTracker.confirmedNoPendingRequests()) {
        break;
      }
      Optional<ScheduledRequestBatch<TX>> maybeBatch;
      try {
        maybeBatch = coordinator.coordinateNextBatch(this::flushInWindowLogTransaction);
      } catch (CoreRequestExecutionException failure) {
        handleAbortedRequestWindow(failure);
        throw failure;
      } catch (RuntimeException | Error unexpected) {
        streamingPump.tap().onChunkAborted();
        throw unexpected;
      }
      if (maybeBatch.isEmpty()) {
        // Bounded by idleDrainTimeout even under continuous traffic, so a request whose window
        // calls are deferred (for example while source visibility is pending) is retried.
        streamingPump.drainStreaming("request-idle-drain", idleDrainTimeout, idleDrainTimeout);
        continue;
      }
      ScheduledRequestBatch<TX> batch = maybeBatch.orElseThrow();
      boolean acknowledged = false;
      try {
        if (!batch.emittedEvents().isEmpty()) {
          streamingPump.appendThroughEventSink(
              "request-batch-" + batch.request().requestId(),
              batch.checkpointTransaction().commitTimestamp(),
              batch.emittedEvents(),
              false);
        }
        effectiveHook.beforeAcknowledge(batch);
        coordinator.acknowledgeCompletedBatch(batch);
        acknowledged = true;
        observer.onRequestBatch(batch);
        pendingRequestCountTracker.markRequestCompleted(batch.finalRequestBatch());
        pendingRequestCountTracker.publishConfirmedIfChanged();
        streamingPump.markCheckpointAdvanced(batch.checkpointTransaction());
      } finally {
        if (!acknowledged) {
          streamingPump.tap().onChunkAborted();
        }
      }
    }
    boolean interrupted = Thread.interrupted();
    boolean stopping = stopRequested.get() || streamingPump.isStopRequested() || interrupted;
    try {
      pendingRequestCountTracker.publishZero();
      if (stopping) {
        streamingPump.tap().onShutdownFlush();
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  public void runUntilStopped(DumpRequestCoordinator<TX> coordinator, String streamingStageLabel)
      throws Exception {
    Objects.requireNonNull(coordinator, "coordinator");
    requireNonBlank(streamingStageLabel, "streamingStageLabel");
    PendingRequestCountTracker<TX> pendingRequestCountTracker =
        new PendingRequestCountTracker<>(
            coordinator, observer, pendingRequestCountRefreshInterval);
    IdlePollBackoff idlePollBackoff = new IdlePollBackoff(streamingPump);

    while (!isStopRequested()) {
      streamingPump.emitHeartbeatIfDue(java.time.Instant.now());
      pendingRequestCountTracker.refreshIfDue();
      Optional<ScheduledRequestBatch<TX>> maybeBatch;
      try {
        maybeBatch = coordinator.coordinateNextBatch(this::flushInWindowLogTransaction);
      } catch (CoreRequestExecutionException failure) {
        handleAbortedRequestWindow(failure);
        if (!isRetryableRequestFailure(failure)) {
          throw failure;
        }
        logRetriedFailure(failure);
        streamingPump.sleepPollInterval(idlePollBackoff.nextSleepIntervalAfterIdle());
        continue;
      } catch (RuntimeException | Error unexpected) {
        streamingPump.tap().onChunkAborted();
        throw unexpected;
      }
      if (maybeBatch.isPresent()) {
        ScheduledRequestBatch<TX> batch = maybeBatch.orElseThrow();
        // MDC requestId scope for the life of this batch's emit/ack. Every log line from the
        // sink, coordinator, or observer during this stretch carries the id for grep-friendly
        // debugging.
        boolean acknowledged = false;
        try (MDC.MDCCloseable ignored = MDC.putCloseable("requestId", batch.request().requestId())) {
          if (!batch.emittedEvents().isEmpty()) {
            streamingPump.appendThroughEventSink(
                "request-batch-" + batch.request().requestId(),
                batch.checkpointTransaction().commitTimestamp(),
                batch.emittedEvents(),
                false);
          }
          coordinator.acknowledgeCompletedBatch(batch);
          acknowledged = true;
          observer.onRequestBatch(batch);
          pendingRequestCountTracker.markRequestCompleted(batch.finalRequestBatch());
          pendingRequestCountTracker.publishIfChanged();
          streamingPump.markCheckpointAdvanced(batch.checkpointTransaction());
        } finally {
          if (!acknowledged) {
            streamingPump.tap().onChunkAborted();
          }
        }
        idlePollBackoff.reset();
        continue;
      }
      if (streamingPump.drainOneTransaction(streamingStageLabel)) {
        idlePollBackoff.reset();
        continue;
      }
      streamingPump.flushIfDue(streamingStageLabel, "batched-time");
      streamingPump.sleepPollInterval(idlePollBackoff.nextSleepIntervalAfterIdle());
    }
    // Clear interrupt status around shutdown forceFlush so NIO/H2 MVStore checkpoint commits
    // are not aborted with ClosedByInterruptException, then restore it for callers.
    boolean interrupted = Thread.interrupted();
    try {
      pendingRequestCountTracker.publishZero();
      streamingPump.forceFlush(streamingStageLabel, "shutdown");
      streamingPump.tap().onShutdownFlush();
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  public void requestStop() {
    stopRequested.set(true);
    streamingPump.requestStop();
  }

  private boolean isStopRequested() {
    return stopRequested.get()
        || streamingPump.isStopRequested()
        || Thread.currentThread().isInterrupted();
  }

  /**
   * Flushes one pre-{@code HIGH} in-window {@code LOG} transaction directly to the sink without
   * recording or advancing {@code STREAM_CHECKPOINT} or acknowledging the source slot.
   * Checkpoints advance only after {@code HIGH} arrives, surviving {@code SELECT} rows flush, and
   * local dump progress commits.
   */
  private void flushInWindowLogTransaction(
      String requestId, TableId activeTableId, TX transaction, List<ChangeEvent> logEvents) {
    if (logEvents == null || logEvents.isEmpty()) {
      return;
    }
    try (MDC.MDCCloseable ignored = MDC.putCloseable("requestId", requestId)) {
      streamingPump.appendThroughEventSink(
          "request-batch-" + requestId,
          transaction.commitTimestamp(),
          logEvents,
          false);
      observer.onInWindowLogBatch(requestId, activeTableId, transaction, logEvents);
    }
  }

  private void handleAbortedRequestWindow(CoreRequestExecutionException failure) {
    try {
      if (!failure.consumedLogEvents().isEmpty()) {
        streamingPump.appendThroughEventSink(
            "aborted-window-log-flush",
            failure.lastConsumedCommitTimestamp(),
            failure.consumedLogEvents(),
            false);
      }
    } finally {
      streamingPump.tap().onChunkAborted();
    }
  }

  private static boolean isRetryableRequestFailure(CoreRequestExecutionException failure) {
    Throwable cause = failure.getCause();
    if (cause == null) {
      // Window wait timeouts and reopen aborts carry no underlying failure cause and are retryable.
      return true;
    }
    return RuntimeFailureClassifier.classifySource(cause)
        == RuntimeFailureDisposition.RETRYABLE_AVAILABILITY;
  }

  /** One WARN line at most every 30 s for request windows that failed and are retried. */
  private void logRetriedFailure(CoreRequestExecutionException failure) {
    retriedFailuresSinceLog++;
    long now = System.nanoTime();
    if (retriedFailureLogged
        && now - retriedFailureLoggedAtNanos < RETRIED_FAILURE_LOG_INTERVAL_NANOS) {
      return;
    }
    log.warn(
        "request window failed and will be retried ({} failure(s) since the last report): {}",
        retriedFailuresSinceLog,
        failure.getMessage(),
        failure.getCause());
    retriedFailureLogged = true;
    retriedFailureLoggedAtNanos = now;
    retriedFailuresSinceLog = 0;
  }

  @FunctionalInterface
  public interface RequestBatchHook<TX extends SourceTransaction<?>> {
    void beforeAcknowledge(ScheduledRequestBatch<TX> batch) throws Exception;

    static <TX extends SourceTransaction<?>> RequestBatchHook<TX> noop() {
      return batch -> {};
    }
  }

  static final class IdlePollBackoff {
    private final RuntimeStreamingPump<?> streamingPump;
    private Duration currentInterval;

    IdlePollBackoff(RuntimeStreamingPump<?> streamingPump) {
      this.streamingPump = Objects.requireNonNull(streamingPump, "streamingPump");
      this.currentInterval = this.streamingPump.initialPollInterval();
    }

    Duration currentInterval() {
      return currentInterval;
    }

    Duration nextSleepIntervalAfterIdle() {
      Duration interval = currentInterval;
      currentInterval = streamingPump.nextPollInterval(currentInterval);
      return interval;
    }

    void reset() {
      currentInterval = streamingPump.initialPollInterval();
    }
  }

  static final class PendingRequestCountTracker<TX extends SourceTransaction<?>> {
    private final DumpRequestCoordinator<TX> coordinator;
    private final RuntimeLoopObserver<TX> observer;
    private final long refreshIntervalNanos;
    private final java.util.function.LongSupplier nanoClock;

    private long nextRefreshAtNanos;
    private boolean initialized;
    private int latestCount = -1;
    private int lastPublishedCount = Integer.MIN_VALUE;
    // False while latestCount holds a value counted down in memory since the last read of the
    // coordinator's count.
    private boolean latestCountReadFromCoordinator;

    PendingRequestCountTracker(
        DumpRequestCoordinator<TX> coordinator,
        RuntimeLoopObserver<TX> observer,
        Duration refreshInterval) {
      this(coordinator, observer, refreshInterval, System::nanoTime);
    }

    PendingRequestCountTracker(
        DumpRequestCoordinator<TX> coordinator,
        RuntimeLoopObserver<TX> observer,
        Duration refreshInterval,
        java.util.function.LongSupplier nanoClock) {
      this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
      this.observer = Objects.requireNonNull(observer, "observer");
      this.refreshIntervalNanos = requirePositive(refreshInterval, "refreshInterval").toNanos();
      this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
    }

    void refreshIfDue() {
      long now = nanoClock.getAsLong();
      if (initialized && now - nextRefreshAtNanos < 0L) {
        return;
      }
      refresh(now);
    }

    void refreshNow() {
      refresh(nanoClock.getAsLong());
    }

    private void markRequestCompleted(boolean requestCompleted) {
      if (!requestCompleted || latestCount < 0) {
        return;
      }
      latestCount = Math.max(0, latestCount - 1);
      latestCountReadFromCoordinator = false;
    }

    private void publishZero() {
      latestCount = 0;
      publishIfChanged();
    }

    /**
     * Whether the coordinator reports no pending request. A zero that was reached by counting
     * completed requests down in memory is read again from the coordinator first: a request
     * submitted since the last refresh is not in that count, and a drain that trusted it would
     * return with the request still queued.
     */
    private boolean confirmedNoPendingRequests() {
      if (latestCount != 0) {
        return false;
      }
      if (!latestCountReadFromCoordinator) {
        refreshNow();
      }
      return latestCount == 0;
    }

    /**
     * Publishes the count after a request completed in a drain. A zero counted down in memory is
     * read again from the coordinator first, so the observer never sees a zero while a request
     * submitted in the meantime is queued.
     */
    private void publishConfirmedIfChanged() {
      if (latestCount == 0 && !latestCountReadFromCoordinator) {
        refreshNow();
      }
      publishIfChanged();
    }

    private void publishIfChanged() {
      if (latestCount < 0) {
        return;
      }
      if (lastPublishedCount == latestCount) {
        return;
      }
      lastPublishedCount = latestCount;
      observer.onPendingRequestCountChanged(latestCount);
    }

    private void refresh(long now) {
      int pendingRequestCount = coordinator.pendingRequestCount();
      nextRefreshAtNanos = now + refreshIntervalNanos;
      initialized = true;
      if (pendingRequestCount < 0) {
        return;
      }
      latestCount = pendingRequestCount;
      latestCountReadFromCoordinator = true;
      publishIfChanged();
    }
  }

  private static Duration requirePositive(Duration value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isZero() || value.isNegative()) {
      throw new IllegalArgumentException(name + " must be > 0");
    }
    return value;
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }
}
