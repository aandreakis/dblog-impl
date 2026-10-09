package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.core.model.TableId;
import java.util.Objects;

/**
 * Replica-identity state for one PostgreSQL table, and whether the table is a parent: a partitioned
 * table, or a table with inheritance children.
 */
public record PostgresReplicaIdentityState(
    TableId tableId,
    PostgresReplicaIdentity replicaIdentity,
    boolean partitioned,
    boolean hasChildren) {
  public PostgresReplicaIdentityState {
    Objects.requireNonNull(tableId, "tableId");
    Objects.requireNonNull(replicaIdentity, "replicaIdentity");
  }

  /** The state of a table that is neither partitioned nor has inheritance children. */
  public PostgresReplicaIdentityState(TableId tableId, PostgresReplicaIdentity replicaIdentity) {
    this(tableId, replicaIdentity, false, false);
  }
}
