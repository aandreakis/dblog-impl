package io.github.aandreakis.dblog.runtime.loop;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.core.request.CoreRequestExecutionException;
import io.github.aandreakis.dblog.core.request.DumpRequestCoordinator;
import io.github.aandreakis.dblog.core.request.ScheduledRequestBatch;
import io.github.aandreakis.dblog.runtime.observer.RuntimeLoopObserver;
import java.time.Duration;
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

    while (!stopRequested.get()) {
      if (pendingRequestCountTracker.confirmedNoPendingRequests()) {
        break;
      }
      streamingPump.emitHeartbeatIfDue(java.time.Instant.now());
      pendingRequestCountTracker.refreshIfDue();
      if (pendingRequestCountTracker.confirmedNoPendingRequests()) {
        break;
      }
      Optional<ScheduledRequestBatch<TX>> maybeBatch = coordinator.coordinateNextBatch();
      if (maybeBatch.isEmpty()) {
        // Bounded by idleDrainTimeout even under continuous traffic, so a request whose window
        // calls are deferred (for example while source visibility is pending) is retried.
        streamingPump.drainStreaming("request-idle-drain", idleDrainTimeout, idleDrainTimeout);
        continue;
      }
      ScheduledRequestBatch<TX> batch = maybeBatch.orElseThrow();
      observer.onRequestBatch(batch);
      streamingPump.appendThroughEventSink(
          "request-batch-" + batch.request().requestId(),
          batch.checkpointTransaction().commitTimestamp(),
          batch.emittedEvents());
      effectiveHook.beforeAcknowledge(batch);
      coordinator.acknowledgeCompletedBatch(batch);
      pendingRequestCountTracker.markRequestCompleted(batch.finalRequestBatch());
      pendingRequestCountTracker.publishConfirmedIfChanged();
      streamingPump.markCheckpointAdvanced(batch.checkpointTransaction());
    }
    pendingRequestCountTracker.publishZero();
  }

  public void runUntilStopped(DumpRequestCoordinator<TX> coordinator, String streamingStageLabel)
      throws Exception {
    Objects.requireNonNull(coordinator, "coordinator");
    requireNonBlank(streamingStageLabel, "streamingStageLabel");
    PendingRequestCountTracker<TX> pendingRequestCountTracker =
        new PendingRequestCountTracker<>(
            coordinator, observer, pendingRequestCountRefreshInterval);
    IdlePollBackoff idlePollBackoff = new IdlePollBackoff(streamingPump);

    while (!stopRequested.get()) {
      streamingPump.emitHeartbeatIfDue(java.time.Instant.now());
      pendingRequestCountTracker.refreshIfDue();
      Optional<ScheduledRequestBatch<TX>> maybeBatch;
      try {
        maybeBatch = coordinator.coordinateNextBatch();
      } catch (CoreRequestExecutionException failure) {
        logRetriedFailure(failure);
        streamingPump.sleepPollInterval(idlePollBackoff.nextSleepIntervalAfterIdle());
        continue;
      }
      if (maybeBatch.isPresent()) {
        ScheduledRequestBatch<TX> batch = maybeBatch.orElseThrow();
        // MDC requestId scope for the life of this batch's emit/ack. Every log line from the
        // sink, coordinator, or observer during this stretch carries the id for grep-friendly
        // debugging.
        try (MDC.MDCCloseable ignored = MDC.putCloseable("requestId", batch.request().requestId())) {
          observer.onRequestBatch(batch);
          streamingPump.appendThroughEventSink(
              "request-batch-" + batch.request().requestId(),
              batch.checkpointTransaction().commitTimestamp(),
              batch.emittedEvents());
          coordinator.acknowledgeCompletedBatch(batch);
          pendingRequestCountTracker.markRequestCompleted(batch.finalRequestBatch());
          pendingRequestCountTracker.publishIfChanged();
          streamingPump.markCheckpointAdvanced(batch.checkpointTransaction());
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
    pendingRequestCountTracker.publishZero();
    streamingPump.forceFlush(streamingStageLabel, "shutdown");
  }

  public void requestStop() {
    stopRequested.set(true);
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

  private static final class PendingRequestCountTracker<TX extends SourceTransaction<?>> {
    private final DumpRequestCoordinator<TX> coordinator;
    private final RuntimeLoopObserver<TX> observer;
    private final long refreshIntervalNanos;

    private long nextRefreshAtNanos;
    private int latestCount = -1;
    private int lastPublishedCount = Integer.MIN_VALUE;
    // False while latestCount holds a value counted down in memory since the last read of the
    // coordinator's count.
    private boolean latestCountReadFromCoordinator;

    private PendingRequestCountTracker(
        DumpRequestCoordinator<TX> coordinator,
        RuntimeLoopObserver<TX> observer,
        Duration refreshInterval) {
      this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
      this.observer = Objects.requireNonNull(observer, "observer");
      this.refreshIntervalNanos = requirePositive(refreshInterval, "refreshInterval").toNanos();
    }

    private void refreshIfDue() {
      long now = System.nanoTime();
      if (now < nextRefreshAtNanos) {
        return;
      }
      refresh(now);
    }

    private void refreshNow() {
      refresh(System.nanoTime());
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
