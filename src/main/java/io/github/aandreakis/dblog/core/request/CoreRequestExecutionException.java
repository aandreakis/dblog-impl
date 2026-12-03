package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.core.model.ChangeEvent;
import java.time.Instant;
import java.util.List;

/**
 * Core-owned retryable failure for request coordination when a lower-level runtime port fails or
 * a watermark window wait times out.
 *
 * <p>When a window wait aborts after already consuming pure-{@code LOG} events from an un-reopened
 * runtime stream, those events are carried on {@link #consumedLogEvents()} so the runtime pump can
 * flush them to the sink before retrying the window without dropping live changes.
 */
public class CoreRequestExecutionException extends RuntimeException {
  private final List<ChangeEvent> consumedLogEvents;
  private final Instant lastConsumedCommitTimestamp;

  public CoreRequestExecutionException(String message) {
    this(message, null, List.of(), null);
  }

  public CoreRequestExecutionException(String message, Throwable cause) {
    this(message, cause, List.of(), null);
  }

  public CoreRequestExecutionException(
      String message,
      List<ChangeEvent> consumedLogEvents,
      Instant lastConsumedCommitTimestamp) {
    this(message, null, consumedLogEvents, lastConsumedCommitTimestamp);
  }

  public CoreRequestExecutionException(
      String message,
      Throwable cause,
      List<ChangeEvent> consumedLogEvents,
      Instant lastConsumedCommitTimestamp) {
    super(message, cause);
    this.consumedLogEvents =
        consumedLogEvents == null ? List.of() : List.copyOf(consumedLogEvents);
    this.lastConsumedCommitTimestamp = lastConsumedCommitTimestamp;
  }

  public List<ChangeEvent> consumedLogEvents() {
    return consumedLogEvents;
  }

  public Instant lastConsumedCommitTimestamp() {
    return lastConsumedCommitTimestamp;
  }
}
