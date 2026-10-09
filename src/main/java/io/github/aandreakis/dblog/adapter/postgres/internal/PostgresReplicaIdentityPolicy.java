package io.github.aandreakis.dblog.adapter.postgres.internal;

import java.util.Objects;

/** Small fail-closed policy helper around PostgreSQL replica identity and parent tables. */
public final class PostgresReplicaIdentityPolicy {
  /**
   * Captured tables must be leaf tables. Changes to a partition or an inheritance child are
   * published under the child's own name, and dump and repair reads select without {@code ONLY},
   * so a window could keep a parent row that a child's change made stale; inheritance children can
   * also repeat a parent's primary key.
   */
  public void requireLeafTable(PostgresReplicaIdentityState state) {
    Objects.requireNonNull(state, "state");
    if (state.partitioned() || state.hasChildren()) {
      throw new IllegalStateException(
          "captured PostgreSQL tables must be leaf tables: "
              + state.tableId().displayName()
              + (state.partitioned() ? " is a partitioned table" : " has inheritance children")
              + "; capture its partitions or child tables instead");
    }
  }

  public void requireReplicaIdentityFull(PostgresReplicaIdentityState state) {
    Objects.requireNonNull(state, "state");
    if (state.replicaIdentity() != PostgresReplicaIdentity.FULL) {
      throw new IllegalStateException(
          "captured PostgreSQL tables must use REPLICA IDENTITY FULL: "
              + state.tableId().displayName()
              + " uses "
              + state.replicaIdentity());
    }
  }
}
