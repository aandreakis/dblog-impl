package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.config.PostgresResourceOwnership;
import io.github.aandreakis.dblog.runtime.host.RuntimeFailureClassifier;
import io.github.aandreakis.dblog.runtime.host.RuntimeFailureDisposition;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import org.junit.jupiter.api.Test;

class JdbcPostgresReplicationSlotManagerTests {
  @Test
  void activeLogicalSlotThrowsRetryableTransientAvailabilityException() throws Exception {
    Connection connection = mockSlotQueryConnection(true, "reserved", "");
    PostgresReplicationSlotConfig config =
        new PostgresReplicationSlotConfig(
            "slot_orders",
            "appdb",
            "pgoutput",
            false,
            false,
            false,
            PostgresResourceOwnership.DBLOG_MANAGED);

    Throwable failure =
        catchThrowable(
            () -> new JdbcPostgresReplicationSlotManager().ensureLogicalSlot(connection, config));

    assertThat(failure)
        .isInstanceOf(SQLTransientConnectionException.class)
        .hasMessageContaining("already active")
        .hasMessageContaining("slot_orders");
    assertThat(((SQLException) failure).getSQLState()).isEqualTo("55006");
    assertThat(RuntimeFailureClassifier.classifySource(failure))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
  }

  @Test
  void lostLogicalSlotStillFailsClosedAsNonRetryableContractBreach() throws Exception {
    Connection connection = mockSlotQueryConnection(false, "lost", "");
    PostgresReplicationSlotConfig config =
        new PostgresReplicationSlotConfig(
            "slot_orders",
            "appdb",
            "pgoutput",
            false,
            false,
            false,
            PostgresResourceOwnership.DBLOG_MANAGED);

    assertThatThrownBy(
            () -> new JdbcPostgresReplicationSlotManager().ensureLogicalSlot(connection, config))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("invalid or lost");
  }

  private static Connection mockSlotQueryConnection(
      boolean active, String walStatus, String invalidationReason) throws Exception {
    Connection connection = mock(Connection.class);
    DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.getDatabaseMajorVersion()).thenReturn(17);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString("slot_name")).thenReturn("slot_orders");
    when(resultSet.getString("slot_type")).thenReturn("logical");
    when(resultSet.getString("database")).thenReturn("appdb");
    when(resultSet.getString("plugin")).thenReturn("pgoutput");
    when(resultSet.getBoolean("temporary")).thenReturn(false);
    when(resultSet.getBoolean("active")).thenReturn(active);
    when(resultSet.getBoolean("two_phase")).thenReturn(false);
    when(resultSet.getBoolean("failover")).thenReturn(false);
    when(resultSet.getString("restart_lsn")).thenReturn("0/16DA010");
    when(resultSet.getString("confirmed_flush_lsn")).thenReturn("0/16DA018");
    when(resultSet.getString("wal_status")).thenReturn(walStatus);
    when(resultSet.getString("invalidation_reason")).thenReturn(invalidationReason);
    return connection;
  }
}
