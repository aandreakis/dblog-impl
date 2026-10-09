package io.github.aandreakis.dblog.adapter.postgres;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * One committed PostgreSQL logical-replication transaction in the adapter.
 *
 * <p>This is intentionally simple for now and carries already-materialized neutral events.
 *
 * <p>{@code transactionId} is the display id (the BEGIN id in its historical signed 32-bit form).
 * {@code transactionXid} is the same BEGIN id read as an unsigned 32-bit value (0 to 2^32 - 1),
 * used by the commit-visibility check.
 */
public record PostgresPgoutputTransaction(
    String transactionId,
    long transactionXid,
    PostgresLsn beginFinalLsn,
    PostgresLsn commitLsn,
    PostgresLsn endLsn,
    PostgresLsn checkpointLsn,
    Instant commitTimestamp,
    List<ChangeEvent> events)
    implements SourceTransaction<PostgresLsn> {
  public PostgresPgoutputTransaction {
    transactionId = requireNonBlank(transactionId, "transactionId");
    if (transactionXid < 0 || transactionXid > 0xFFFF_FFFFL) {
      throw new IllegalArgumentException(
          "transactionXid must be an unsigned 32-bit value but was " + transactionXid);
    }
    beginFinalLsn = Objects.requireNonNull(beginFinalLsn, "beginFinalLsn");
    commitLsn = Objects.requireNonNull(commitLsn, "commitLsn");
    endLsn = Objects.requireNonNull(endLsn, "endLsn");
    checkpointLsn = Objects.requireNonNull(checkpointLsn, "checkpointLsn");
    commitTimestamp = Objects.requireNonNull(commitTimestamp, "commitTimestamp");
    events = List.copyOf(Objects.requireNonNull(events, "events"));
  }

  @Override
  public PostgresLsn checkpointPosition() {
    return checkpointLsn;
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }
}
