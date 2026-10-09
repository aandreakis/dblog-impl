package io.github.aandreakis.dblog.adapter.api;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * A source read for a dump or repair was refused because transactions the runtime already
 * processed from the log are not yet visible to new reads on the source.
 *
 * <p>Nothing was read and no window was completed, so no progress changes; the request coordinator
 * retries the read later. The pending transaction ids and how long each has been pending are
 * carried for log messages and metrics only.
 *
 * <p>This is deliberately not an {@link IllegalArgumentException}: request coordination treats
 * those as invalid request input.
 */
public final class SourceVisibilityPendingException extends RuntimeException {
  private static final int MAX_IDS_IN_MESSAGE = 10;

  private final Map<String, Duration> pendingTransactions;

  public SourceVisibilityPendingException(String reason, Map<String, Duration> pendingTransactions) {
    this(reason, pendingTransactions, pendingTransactions == null ? 0 : pendingTransactions.size());
  }

  /**
   * @param pendingTransactions pending transaction ids (adapter-specific display form) and how long
   *     each has been pending, possibly truncated by the caller
   * @param pendingCount the total number of pending transactions
   */
  public SourceVisibilityPendingException(
      String reason, Map<String, Duration> pendingTransactions, int pendingCount) {
    super(message(reason, pendingTransactions, pendingCount));
    this.pendingTransactions =
        Collections.unmodifiableMap(
            new LinkedHashMap<>(Objects.requireNonNull(pendingTransactions, "pendingTransactions")));
  }

  /** Pending transaction ids and how long each has been pending; for messages and metrics only. */
  public Map<String, Duration> pendingTransactions() {
    return pendingTransactions;
  }

  private static String message(
      String reason, Map<String, Duration> pendingTransactions, int pendingCount) {
    Objects.requireNonNull(reason, "reason");
    Objects.requireNonNull(pendingTransactions, "pendingTransactions");
    String listed =
        pendingTransactions.entrySet().stream()
            .limit(MAX_IDS_IN_MESSAGE)
            .map(entry -> entry.getKey() + " (pending " + entry.getValue().toMillis() + " ms)")
            .collect(Collectors.joining(", "));
    int unlisted = Math.max(0, pendingCount - Math.min(MAX_IDS_IN_MESSAGE, pendingTransactions.size()));
    return reason
        + "; pending transactions="
        + pendingCount
        + " ["
        + listed
        + (unlisted > 0 ? ", ... " + unlisted + " more" : "")
        + "]";
  }
}
