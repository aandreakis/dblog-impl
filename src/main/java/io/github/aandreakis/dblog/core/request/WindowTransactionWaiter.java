package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.reconcile.WindowReconciler;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Shared, progress-aware waiter and reconciliation loop driver for committed transactions inside
 * an open watermark window.
 *
 * <p>Used by both {@link DefaultDumpWindowCoordinator} and
 * {@link DefaultTargetedRepairCoordinator} so dump chunks, dump 0-row drains, targeted repairs,
 * and targeted-repair 0-row drains all obey one contract:
 *
 * <ul>
 *   <li><b>Per-transaction incremental streaming:</b> pre-{@code HIGH} {@code LOG} events are
 *       drained via {@link WindowReconciler.ReconciliationSession#applyAndDrain(List)} and passed
 *       immediately to {@link WindowLogConsumer}, keeping session memory strictly bounded to the
 *       chunk's remaining snapshot rows.
 *   <li><b>At-least-once poll ({@code do/while}):</b> every wait polls
 *       {@link WatermarkWindowRuntime#readPendingTransaction()} at least once before evaluating
 *       the deadline, so a GC pause or tiny timeout cannot cause a spurious 0-poll timeout when
 *       the high watermark is already queued.
 *   <li><b>Composed deadlines:</b> each poll enforces {@code min(idleDeadline, windowDeadline)}
 *       with monotonic {@link System#nanoTime()} arithmetic, distinguishing
 *       {@link WindowWaitTimeoutException.TimeoutKind#IDLE_TRANSACTION_TIMEOUT} from
 *       {@link WindowWaitTimeoutException.TimeoutKind#MAX_WINDOW_DURATION_EXCEEDED} and recording
 *       whether the matching low watermark was received.
 *   <li><b>Reopen-aware abort handling:</b> a runtime reopen detected on either side of a poll or
 *       during a checked failure leaves {@code consumedLogEvents} empty so the reopened runtime
 *       replays from its last checkpoint. On the streaming path, pre-{@code HIGH} {@code LOG}
 *       transactions have already been handed to {@link WindowLogConsumer}, so
 *       {@code consumedLogEvents} is always empty.
 * </ul>
 */
final class WindowTransactionWaiter<TX extends SourceTransaction<?>> {
  static final long MAX_WINDOW_WAIT_MULTIPLIER = 10L;
  private static final long MAX_SAFE_NANOS = Long.MAX_VALUE / 4L;

  private final String adapterLabel;
  private final String transactionLabel;
  private final String windowDescription;
  private final WatermarkWindowRuntime<TX> runtime;
  private final Duration idleWaitTimeout;
  private final Duration maxWindowDuration;
  private final Duration pollInterval;
  private final long idleWaitNanos;
  private final long maxWindowDurationNanos;
  private final long pollIntervalNanos;
  private final LongSupplier nanoClock;
  private final Sleeper sleeper;

  WindowTransactionWaiter(
      String adapterLabel,
      String transactionLabel,
      String windowDescription,
      WatermarkWindowRuntime<TX> runtime,
      Duration idleWaitTimeout,
      Duration pollInterval) {
    this(
        adapterLabel,
        transactionLabel,
        windowDescription,
        runtime,
        idleWaitTimeout,
        defaultMaxWindowDuration(idleWaitTimeout),
        pollInterval,
        System::nanoTime,
        Sleeper.threadSleep());
  }

  WindowTransactionWaiter(
      String adapterLabel,
      String transactionLabel,
      String windowDescription,
      WatermarkWindowRuntime<TX> runtime,
      Duration idleWaitTimeout,
      Duration maxWindowDuration,
      Duration pollInterval) {
    this(
        adapterLabel,
        transactionLabel,
        windowDescription,
        runtime,
        idleWaitTimeout,
        maxWindowDuration,
        pollInterval,
        System::nanoTime,
        Sleeper.threadSleep());
  }

  WindowTransactionWaiter(
      String adapterLabel,
      String transactionLabel,
      String windowDescription,
      WatermarkWindowRuntime<TX> runtime,
      Duration idleWaitTimeout,
      Duration pollInterval,
      LongSupplier nanoClock,
      Sleeper sleeper) {
    this(
        adapterLabel,
        transactionLabel,
        windowDescription,
        runtime,
        idleWaitTimeout,
        defaultMaxWindowDuration(idleWaitTimeout),
        pollInterval,
        nanoClock,
        sleeper);
  }

  WindowTransactionWaiter(
      String adapterLabel,
      String transactionLabel,
      String windowDescription,
      WatermarkWindowRuntime<TX> runtime,
      Duration idleWaitTimeout,
      Duration maxWindowDuration,
      Duration pollInterval,
      LongSupplier nanoClock,
      Sleeper sleeper) {
    this.adapterLabel = Objects.requireNonNull(adapterLabel, "adapterLabel");
    this.transactionLabel = Objects.requireNonNull(transactionLabel, "transactionLabel");
    this.windowDescription = Objects.requireNonNull(windowDescription, "windowDescription");
    this.runtime = Objects.requireNonNull(runtime, "runtime");
    this.idleWaitTimeout = positiveDuration(idleWaitTimeout, "transactionWaitTimeout");
    this.maxWindowDuration = positiveDuration(maxWindowDuration, "maxWindowDuration");
    if (this.maxWindowDuration.compareTo(this.idleWaitTimeout) < 0) {
      throw new IllegalArgumentException(
          "maxWindowDuration ("
              + this.maxWindowDuration
              + ") must be >= transactionWaitTimeout ("
              + this.idleWaitTimeout
              + ")");
    }
    this.pollInterval = positiveDuration(pollInterval, "pollInterval");
    this.idleWaitNanos = saturatingNanos(this.idleWaitTimeout);
    this.maxWindowDurationNanos =
        Math.max(this.idleWaitNanos, saturatingNanos(this.maxWindowDuration));
    this.pollIntervalNanos = saturatingNanos(this.pollInterval);
    this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
  }

  static Duration defaultMaxWindowDuration(Duration idleWaitTimeout) {
    Duration validated = positiveDuration(idleWaitTimeout, "transactionWaitTimeout");
    try {
      return validated.multipliedBy(MAX_WINDOW_WAIT_MULTIPLIER);
    } catch (ArithmeticException overflow) {
      return validated;
    }
  }

  Duration idleWaitTimeout() {
    return idleWaitTimeout;
  }

  Duration maxWindowDuration() {
    return maxWindowDuration;
  }

  record ReconciledWindow<TX extends SourceTransaction<?>>(
      List<ChangeEvent> finalBatchEvents, TX checkpointTransaction) {}

  ReconciledWindow<TX> reconcileUntilHigh(
      String requestId,
      TableId activeTableId,
      String windowRunId,
      WindowReconciler.ReconciliationSession reconciliationSession,
      WindowLogConsumer<TX> logConsumer) {
    Objects.requireNonNull(requestId, "requestId");
    Objects.requireNonNull(activeTableId, "activeTableId");
    Objects.requireNonNull(reconciliationSession, "reconciliationSession");
    Objects.requireNonNull(logConsumer, "logConsumer");

    Supplier<List<ChangeEvent>> unconsumedFallback =
        logConsumer instanceof WindowLogConsumer.Buffering<TX> buffering
            ? buffering::snapshot
            : List::of;

    WaitSession waitSession = openSession(windowRunId, reconciliationSession::lowWatermarkSeen);
    while (true) {
      PolledTransaction<TX> polled = waitSession.awaitNextTransaction(unconsumedFallback);
      TX transaction = polled.transaction();
      List<ChangeEvent> emitted = reconciliationSession.applyAndDrain(transaction.events());
      if (reconciliationSession.chunkCompleted()) {
        List<ChangeEvent> finalEvents =
            logConsumer instanceof WindowLogConsumer.Buffering<TX> buffering
                ? buffering.combineWithFinal(emitted)
                : emitted;
        return new ReconciledWindow<>(finalEvents, transaction);
      }
      if (!emitted.isEmpty()) {
        long consumerStartedNanos = nanoClock.getAsLong();
        try {
          logConsumer.onInWindowLogTransaction(requestId, activeTableId, transaction, emitted);
        } finally {
          waitSession.recordConsumerDurationNanos(
              Math.max(0L, nanoClock.getAsLong() - consumerStartedNanos));
        }
      }
      if (polled.ceilingExceededBeforePoll()) {
        waitSession.failIfWindowCeilingExceeded(unconsumedFallback);
      }
    }
  }

  WaitSession openSession(String windowRunId) {
    return openSession(windowRunId, () -> false);
  }

  WaitSession openSession(String windowRunId, BooleanSupplier lowWatermarkSeenSupplier) {
    return new WaitSession(
        windowRunId,
        nanoClock.getAsLong(),
        Objects.requireNonNull(lowWatermarkSeenSupplier, "lowWatermarkSeenSupplier"));
  }

  record PolledTransaction<TX extends SourceTransaction<?>>(
      TX transaction, boolean ceilingExceededBeforePoll) {}

  final class WaitSession {
    private final String windowRunId;
    private final long windowStartedNanos;
    private long windowDeadlineNanos;
    private long consumerNanos;
    private final BooleanSupplier lowWatermarkSeenSupplier;
    private long transactionsObserved;
    private Instant lastConsumedCommitTimestamp;

    private WaitSession(
        String windowRunId, long windowStartedNanos, BooleanSupplier lowWatermarkSeenSupplier) {
      this.windowRunId = windowRunId;
      this.windowStartedNanos = windowStartedNanos;
      this.windowDeadlineNanos = windowStartedNanos + maxWindowDurationNanos;
      this.lowWatermarkSeenSupplier = lowWatermarkSeenSupplier;
    }

    void recordConsumerDurationNanos(long elapsedNanos) {
      if (elapsedNanos > 0L) {
        consumerNanos += elapsedNanos;
        windowDeadlineNanos += elapsedNanos;
      }
    }

    void failIfWindowCeilingExceeded(Supplier<List<ChangeEvent>> consumedLogEventsSupplier) {
      long now = nanoClock.getAsLong();
      if (transactionsObserved > 0 && windowDeadlineNanos - now <= 0L) {
        requireWindowRun(windowRunId);
        throw timeoutFailure(
            true, now - windowStartedNanos - consumerNanos, consumedLogEventsSupplier.get());
      }
    }

    PolledTransaction<TX> awaitNextTransaction(
        Supplier<List<ChangeEvent>> consumedLogEventsSupplier) {
      Objects.requireNonNull(consumedLogEventsSupplier, "consumedLogEventsSupplier");
      long now = nanoClock.getAsLong();
      boolean ceilingExceededBeforePoll =
          transactionsObserved > 0 && windowDeadlineNanos - now <= 0L;
      long idleDeadlineNanos = now + idleWaitNanos;
      boolean boundedByWindowCeiling =
          ceilingExceededBeforePoll || windowDeadlineNanos - idleDeadlineNanos < 0L;
      long effectiveDeadlineNanos =
          boundedByWindowCeiling ? windowDeadlineNanos : idleDeadlineNanos;

      do {
        requireWindowRun(windowRunId);
        Optional<TX> transaction = pollOnce(consumedLogEventsSupplier);
        if (transaction.isPresent()) {
          TX committed = transaction.orElseThrow();
          transactionsObserved++;
          if (committed.commitTimestamp() != null) {
            lastConsumedCommitTimestamp = committed.commitTimestamp();
          }
          return new PolledTransaction<>(committed, ceilingExceededBeforePoll);
        }
        // Check again after an empty poll: a reopen that outlasted the wait deadline still aborts
        // the window as a reopen instead of ending in a wait timeout.
        requireWindowRun(windowRunId);
        now = nanoClock.getAsLong();
        long remainingNanos = effectiveDeadlineNanos - now;
        if (remainingNanos <= 0L) {
          throw timeoutFailure(
              boundedByWindowCeiling,
              now - windowStartedNanos - consumerNanos,
              consumedLogEventsSupplier.get());
        }
        sleepQuietly(Math.min(pollIntervalNanos, remainingNanos));
      } while (true);
    }

    private Optional<TX> pollOnce(Supplier<List<ChangeEvent>> consumedLogEventsSupplier) {
      try {
        return runtime.readPendingTransaction();
      } catch (RuntimeException ex) {
        throw ex;
      } catch (Exception ex) {
        boolean sameRun = Objects.equals(windowRunId, runtime.currentRunId());
        List<ChangeEvent> consumedLogEvents =
            sameRun ? consumedLogEventsSupplier.get() : List.of();
        Instant commitTimestamp = sameRun ? lastConsumedCommitTimestamp : null;
        throw new CoreRequestExecutionException(
            adapterLabel
                + " failed to await "
                + transactionLabel
                + " during "
                + windowDescription
                + " coordination",
            ex,
            consumedLogEvents,
            commitTimestamp);
      }
    }

    private WindowWaitTimeoutException timeoutFailure(
        boolean hitWindowCeiling, long elapsedWindowNanos, List<ChangeEvent> consumedLogEvents) {
      Duration elapsed = Duration.ofNanos(Math.max(0L, elapsedWindowNanos));
      long elapsedMs = elapsed.toMillis();
      boolean lowWatermarkReceived = lowWatermarkSeenSupplier.getAsBoolean();
      WindowWaitTimeoutException.TimeoutKind kind;
      Duration configuredLimit;
      String message;
      if (hitWindowCeiling) {
        kind = WindowWaitTimeoutException.TimeoutKind.MAX_WINDOW_DURATION_EXCEEDED;
        configuredLimit = maxWindowDuration;
        message =
            "Timed out waiting for watermark window completion while coordinating a "
                + windowDescription
                + " (elapsed="
                + elapsedMs
                + "ms, maxWindowDuration="
                + maxWindowDuration
                + ", transactionsObserved="
                + transactionsObserved
                + ", lowWatermarkReceived="
                + lowWatermarkReceived
                + ")";
      } else {
        kind = WindowWaitTimeoutException.TimeoutKind.IDLE_TRANSACTION_TIMEOUT;
        configuredLimit = idleWaitTimeout;
        message =
            "Timed out waiting for a committed "
                + transactionLabel
                + " while coordinating a "
                + windowDescription
                + " (idleWaitTimeout="
                + idleWaitTimeout
                + ", elapsed="
                + elapsedMs
                + "ms, transactionsObserved="
                + transactionsObserved
                + ", lowWatermarkReceived="
                + lowWatermarkReceived
                + ")";
      }
      return new WindowWaitTimeoutException(
          message,
          kind,
          configuredLimit,
          elapsed,
          transactionsObserved,
          lowWatermarkReceived,
          consumedLogEvents,
          lastConsumedCommitTimestamp);
    }
  }

  /**
   * Fails the open window when the runtime was reopened after the window call returned (for
   * example by the source retry path after a lost connection). A reopened runtime has a new run
   * id, drops the old run's watermarks and restarts the log from the last checkpoint, so the
   * window's high watermark would never arrive. Leaves {@code consumedLogEvents} empty because
   * the reopened runtime replays any already-consumed transactions from the last checkpoint.
   */
  private void requireWindowRun(String windowRunId) {
    if (!Objects.equals(windowRunId, runtime.currentRunId())) {
      throw new CoreRequestExecutionException(
          adapterLabel + " runtime reopened during an open window; the window will be retried");
    }
  }

  private void sleepQuietly(long sleepNanos) {
    if (sleepNanos <= 0L) {
      return;
    }
    try {
      sleeper.sleepNanos(sleepNanos);
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Interrupted while waiting for "
              + transactionLabel
              + "s during "
              + windowDescription
              + " coordination",
          ex);
    }
  }

  private static Duration positiveDuration(Duration duration, String name) {
    Objects.requireNonNull(duration, name);
    if (duration.isZero() || duration.isNegative()) {
      throw new IllegalArgumentException(name + " must be > 0");
    }
    return duration;
  }

  private static long saturatingNanos(Duration duration) {
    try {
      long nanos = duration.toNanos();
      return Math.min(nanos, MAX_SAFE_NANOS);
    } catch (ArithmeticException overflow) {
      return MAX_SAFE_NANOS;
    }
  }

  @FunctionalInterface
  interface Sleeper {
    void sleepNanos(long nanos) throws InterruptedException;

    static Sleeper threadSleep() {
      return nanos -> {
        long millis = nanos / 1_000_000L;
        int extraNanos = (int) (nanos % 1_000_000L);
        Thread.sleep(millis, extraNanos);
      };
    }
  }
}
