package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.adapter.api.ProtocolDriftException;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.MetadataCorruptionException;
import java.util.Set;
import java.util.Map;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

class JdbcPostgresVisibilityProbeTests {
  private final JdbcPostgresVisibilityProbe probe = new JdbcPostgresVisibilityProbe();

  @Test
  void readsRunningWritersWithTheirTablesFromPgLocks() throws Exception {
    Connection connection = mock(Connection.class);
    Statement statement = mock(Statement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(connection.createStatement()).thenReturn(statement);
    when(statement.executeQuery(anyString())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, true, false);
    when(resultSet.getLong(1)).thenReturn(761L, 761L, 766L);
    when(resultSet.getString(2)).thenReturn("appdb", "appdb", "appdb");
    when(resultSet.getString(3)).thenReturn("public", "public", "public");
    when(resultSet.getString(4)).thenReturn("a", "b", "a");

    Map<Long, Set<TableId>> writers = probe.runningWriters(connection);

    assertThat(writers)
        .containsOnlyKeys(761L, 766L)
        .containsEntry(
            761L, Set.of(new TableId("appdb", "public", "a"), new TableId("appdb", "public", "b")))
        .containsEntry(766L, Set.of(new TableId("appdb", "public", "a")));
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(statement).executeQuery(sql.capture());
    assertThat(sql.getValue())
        .contains("pg_catalog.pg_locks", "'transactionid'", "virtualtransaction")
        .contains("'AccessShareLock', 'RowShareLock'", "current_database()", "relpersistence <> 't'");
  }

  @Test
  void readsTheCurrentSnapshotText() throws Exception {
    Connection connection = queryReturning("SELECT pg_current_snapshot()::text", "756:756:");

    assertThat(probe.currentSnapshot(connection)).isEqualTo("756:756:");
  }

  @Test
  void readsWalSenderTimeoutInMillisecondsAndTreatsZeroAsDisabled() throws Exception {
    assertThat(probe.walSenderTimeout(settingsReturning("60000", "ms")))
        .isEqualTo(Duration.ofSeconds(60));
    assertThat(probe.walSenderTimeout(settingsReturning("0", "ms"))).isEqualTo(Duration.ZERO);
    assertThatThrownBy(() -> probe.walSenderTimeout(settingsReturning("soon", "ms")))
        .isInstanceOf(ProtocolDriftException.class);
    assertThatThrownBy(() -> probe.walSenderTimeout(settingsReturning("1", "min")))
        .isInstanceOf(ProtocolDriftException.class);
  }

  @Test
  void readsTheCurrentWalInsertPosition() throws Exception {
    assertThat(
            probe.currentWalInsertLsn(
                queryReturning("SELECT pg_current_wal_insert_lsn()::text", "0/16B3748")))
        .isEqualTo(PostgresLsn.parse("0/16B3748"));
    assertThatThrownBy(
            () ->
                probe.currentWalInsertLsn(
                    queryReturning("SELECT pg_current_wal_insert_lsn()::text", "bogus")))
        .isInstanceOf(ProtocolDriftException.class);
  }

  @Test
  void lowWatermarkWriteReturnsTheSnapshotOfItsOwnUpdateAndKeepsTheSingletonRule()
      throws Exception {
    assertThat(watermarkWriteReturning(1)).isEqualTo("100:105:101");
    assertThatThrownBy(() -> watermarkWriteReturning(0))
        .isInstanceOf(MetadataCorruptionException.class)
        .hasMessageContaining("expected exactly 1 updated row but was 0");
    assertThatThrownBy(() -> watermarkWriteReturning(2))
        .isInstanceOf(MetadataCorruptionException.class)
        .hasMessageContaining("expected exactly 1 updated row but was 2");
  }

  private String watermarkWriteReturning(int rows) throws Exception {
    Connection connection = mock(Connection.class);
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    when(connection.prepareStatement(sql.capture())).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    Boolean[] more = new Boolean[rows + 1];
    for (int index = 0; index < rows; index++) {
      more[index] = true;
    }
    more[rows] = false;
    when(resultSet.next()).thenReturn(more[0], java.util.Arrays.copyOfRange(more, 1, more.length));
    when(resultSet.getString(1)).thenReturn("100:105:101");

    try {
      return probe.writeWatermarkReturningSnapshot(connection, "run-1", new WatermarkToken("lw-1"));
    } finally {
      assertThat(sql.getValue())
          .startsWith("UPDATE \"dblog_meta\".\"watermarks\" SET")
          .endsWith(" RETURNING pg_current_snapshot()::text");
      verify(statement).setString(1, "run-1");
      verify(statement).setString(2, "lw-1");
      verify(statement).setLong(3, 1L);
    }
  }

  private static Connection queryReturning(String sql, String value) throws SQLException {
    Connection connection = mock(Connection.class);
    Statement statement = mock(Statement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(connection.createStatement()).thenReturn(statement);
    when(statement.executeQuery(sql)).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getString(1)).thenReturn(value);
    return connection;
  }

  private static Connection settingsReturning(String setting, String unit) throws SQLException {
    Connection connection = mock(Connection.class);
    Statement statement = mock(Statement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(connection.createStatement()).thenReturn(statement);
    when(statement.executeQuery(anyString())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getString(1)).thenReturn(setting);
    when(resultSet.getString(2)).thenReturn(unit);
    return connection;
  }
}
