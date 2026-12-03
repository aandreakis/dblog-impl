package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.core.model.ChangeEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Typed {@link CoreRequestExecutionException} raised when waiting inside an open watermark window
 * hits either the per-transaction idle wait timeout or the overall maximum window duration.
 */
public final class WindowWaitTimeoutException extends CoreRequestExecutionException {
  public enum TimeoutKind {
    IDLE_TRANSACTION_TIMEOUT,
    MAX_WINDOW_DURATION_EXCEEDED
  }

  private final TimeoutKind kind;
  private final Duration configuredLimit;
  private final Duration elapsed;
  private final long transactionsObserved;
  private final boolean lowWatermarkReceived;

  public WindowWaitTimeoutException(
      String message,
      TimeoutKind kind,
      Duration configuredLimit,
      Duration elapsed,
      long transactionsObserved,
      boolean lowWatermarkReceived,
      List<ChangeEvent> consumedLogEvents,
      Instant lastConsumedCommitTimestamp) {
    super(message, consumedLogEvents, lastConsumedCommitTimestamp);
    this.kind = Objects.requireNonNull(kind, "kind");
    this.configuredLimit = Objects.requireNonNull(configuredLimit, "configuredLimit");
    this.elapsed = Objects.requireNonNull(elapsed, "elapsed");
    this.transactionsObserved = transactionsObserved;
    this.lowWatermarkReceived = lowWatermarkReceived;
  }

  public TimeoutKind kind() {
    return kind;
  }

  public Duration configuredLimit() {
    return configuredLimit;
  }

  public Duration elapsed() {
    return elapsed;
  }

  public long transactionsObserved() {
    return transactionsObserved;
  }

  public boolean lowWatermarkReceived() {
    return lowWatermarkReceived;
  }
}
