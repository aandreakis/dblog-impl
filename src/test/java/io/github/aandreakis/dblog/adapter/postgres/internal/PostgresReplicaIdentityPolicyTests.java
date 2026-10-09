package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.core.model.TableId;
import org.junit.jupiter.api.Test;

class PostgresReplicaIdentityPolicyTests {
  private static final TableId TABLE = new TableId("appdb", "public", "readings");

  private final PostgresReplicaIdentityPolicy policy = new PostgresReplicaIdentityPolicy();

  @Test
  void aPartitionedTableIsRefusedEvenWithoutPartitions() {
    assertThatThrownBy(
            () ->
                policy.requireLeafTable(
                    new PostgresReplicaIdentityState(
                        TABLE, PostgresReplicaIdentity.FULL, true, false)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("must be leaf tables")
        .hasMessageContaining("appdb.public.readings is a partitioned table")
        .hasMessageContaining("capture its partitions or child tables instead");
  }

  @Test
  void aTableWithInheritanceChildrenIsRefused() {
    assertThatThrownBy(
            () ->
                policy.requireLeafTable(
                    new PostgresReplicaIdentityState(
                        TABLE, PostgresReplicaIdentity.FULL, false, true)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("appdb.public.readings has inheritance children");
  }

  @Test
  void aLeafTableIsAccepted() {
    assertThatCode(
            () ->
                policy.requireLeafTable(
                    new PostgresReplicaIdentityState(TABLE, PostgresReplicaIdentity.FULL)))
        .doesNotThrowAnyException();
  }
}
