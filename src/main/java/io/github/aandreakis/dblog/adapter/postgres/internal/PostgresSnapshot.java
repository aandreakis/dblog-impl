package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.adapter.api.ProtocolDriftException;
import java.util.Arrays;
import java.util.Objects;

/**
 * One PostgreSQL snapshot as returned by {@code pg_current_snapshot()::text}: {@code
 * xmin:xmax:xip,...} with 64-bit transaction ids.
 *
 * <p>A transaction with full id {@code x} is finished in the snapshot (committed or aborted, and
 * no longer running) when {@code x < xmin}, or when {@code x < xmax} and {@code x} is not in the
 * in-progress list. On a primary, a transaction finished in one snapshot is finished in every
 * later one.
 */
public final class PostgresSnapshot {
  private static final long LOW_32_BITS = 0xFFFF_FFFFL;

  private final long xmin;
  private final long xmax;
  private final long[] inProgress;

  private PostgresSnapshot(long xmin, long xmax, long[] inProgress) {
    this.xmin = xmin;
    this.xmax = xmax;
    this.inProgress = inProgress;
  }

  /**
   * Parses the text form of {@code pg_current_snapshot()}. Any malformed value is protocol drift,
   * never an {@link IllegalArgumentException}.
   */
  public static PostgresSnapshot parse(String text) {
    if (text == null) {
      throw new ProtocolDriftException("PostgreSQL pg_current_snapshot() returned NULL");
    }
    int firstColon = text.indexOf(':');
    int secondColon = firstColon < 0 ? -1 : text.indexOf(':', firstColon + 1);
    if (firstColon <= 0 || secondColon <= firstColon + 1 || text.indexOf(':', secondColon + 1) >= 0) {
      throw drift(text, "expected xmin:xmax:xip,...");
    }
    long xmin = parseId(text, text.substring(0, firstColon));
    long xmax = parseId(text, text.substring(firstColon + 1, secondColon));
    if (xmin > xmax) {
      throw drift(text, "xmin is above xmax");
    }
    String list = text.substring(secondColon + 1);
    long[] inProgress;
    if (list.isEmpty()) {
      inProgress = new long[0];
    } else {
      String[] parts = list.split(",", -1);
      inProgress = new long[parts.length];
      for (int index = 0; index < parts.length; index++) {
        long id = parseId(text, parts[index]);
        if (id < xmin || id >= xmax) {
          throw drift(text, "in-progress id " + id + " is outside [xmin, xmax)");
        }
        inProgress[index] = id;
      }
      Arrays.sort(inProgress);
    }
    return new PostgresSnapshot(xmin, xmax, inProgress);
  }

  public long xmin() {
    return xmin;
  }

  public long xmax() {
    return xmax;
  }

  /** The in-progress ids in ascending order (a copy). */
  public long[] inProgress() {
    return inProgress.clone();
  }

  /**
   * Maps a 32-bit transaction id (unsigned, as carried by pgoutput BEGIN) to its 64-bit id
   * relative to this snapshot: the one 64-bit id with these low 32 bits in {@code [xmax - 2^31,
   * xmax + 2^31)}. Exact for every transaction that was assigned less than 2^31 ids before this
   * snapshot's {@code xmax}, which covers every transaction still running and every transaction
   * processed shortly before the snapshot.
   *
   * @throws ProtocolDriftException if the result would lie before the first transaction id
   */
  public long toFullTransactionId(long transactionId32) {
    if (transactionId32 < 0 || transactionId32 > LOW_32_BITS) {
      throw new IllegalArgumentException(
          "32-bit transaction id must be in [0, 2^32): " + transactionId32);
    }
    long full = xmax + (int) (transactionId32 - (xmax & LOW_32_BITS));
    if (full < 0) {
      throw new ProtocolDriftException(
          "PostgreSQL transaction id "
              + transactionId32
              + " maps before the first transaction id relative to snapshot xmax "
              + xmax);
    }
    return full;
  }

  /** True when the transaction with this 64-bit id is finished in this snapshot. */
  public boolean isFinished(long fullTransactionId) {
    if (fullTransactionId < xmin) {
      return true;
    }
    return fullTransactionId < xmax && Arrays.binarySearch(inProgress, fullTransactionId) < 0;
  }

  @Override
  public String toString() {
    StringBuilder builder = new StringBuilder().append(xmin).append(':').append(xmax).append(':');
    for (int index = 0; index < inProgress.length; index++) {
      if (index > 0) {
        builder.append(',');
      }
      builder.append(inProgress[index]);
    }
    return builder.toString();
  }

  private static long parseId(String text, String value) {
    if (value.isEmpty()) {
      throw drift(text, "empty transaction id");
    }
    for (int index = 0; index < value.length(); index++) {
      char character = value.charAt(index);
      if (character < '0' || character > '9') {
        throw drift(text, "transaction id is not an unsigned decimal: " + value);
      }
    }
    try {
      return Long.parseLong(value);
    } catch (NumberFormatException overflow) {
      throw new ProtocolDriftException(
          "PostgreSQL snapshot " + quoted(text) + " has a transaction id above 2^63: " + value,
          overflow);
    }
  }

  private static ProtocolDriftException drift(String text, String reason) {
    return new ProtocolDriftException(
        "PostgreSQL pg_current_snapshot() returned an unexpected value " + quoted(text) + ": " + reason);
  }

  private static String quoted(String text) {
    Objects.requireNonNull(text, "text");
    String shown = text.length() > 200 ? text.substring(0, 200) + "..." : text;
    return "'" + shown + "'";
  }
}
