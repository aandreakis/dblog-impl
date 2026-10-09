package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.adapter.api.ProtocolDriftException;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** JDBC implementation of {@link PostgresVisibilityProbe} for a live PostgreSQL primary. */
public final class JdbcPostgresVisibilityProbe implements PostgresVisibilityProbe {
  private static final String CURRENT_SNAPSHOT_SQL = "SELECT pg_current_snapshot()::text";
  private static final String WAL_SENDER_TIMEOUT_SQL =
      "SELECT setting, unit FROM pg_catalog.pg_settings WHERE name = 'wal_sender_timeout'";
  private static final String CURRENT_WAL_INSERT_LSN_SQL = "SELECT pg_current_wal_insert_lsn()::text";
  /** Each running writer with every table it holds a write lock on. */
  private static final String RUNNING_WRITERS_SQL =
      "SELECT DISTINCT x.transactionid::text::bigint, current_database(), n.nspname, c.relname"
          + " FROM pg_catalog.pg_locks x"
          + " JOIN pg_catalog.pg_locks r ON r.virtualtransaction = x.virtualtransaction"
          + " AND r.locktype = 'relation' AND r.granted"
          + " AND r.mode NOT IN ('AccessShareLock', 'RowShareLock')"
          + " AND r.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())"
          + " JOIN pg_catalog.pg_class c ON c.oid = r.relation AND c.relkind IN ('r', 'p')"
          + " AND c.relpersistence <> 't'"
          + " JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace"
          + " WHERE x.locktype = 'transactionid' AND x.mode = 'ExclusiveLock' AND x.granted";

  private final JdbcPostgresWatermarkTableHelper watermarkTable;

  public JdbcPostgresVisibilityProbe() {
    this(new JdbcPostgresWatermarkTableHelper());
  }

  public JdbcPostgresVisibilityProbe(JdbcPostgresWatermarkTableHelper watermarkTable) {
    this.watermarkTable = Objects.requireNonNull(watermarkTable, "watermarkTable");
  }

  @Override
  public String currentSnapshot(Connection connection) throws SQLException {
    return singleText(connection, CURRENT_SNAPSHOT_SQL, "pg_current_snapshot()");
  }

  @Override
  public Map<Long, Set<TableId>> runningWriters(Connection connection) throws SQLException {
    Objects.requireNonNull(connection, "connection");
    Map<Long, Set<TableId>> writers = new HashMap<>();
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(RUNNING_WRITERS_SQL)) {
      while (resultSet.next()) {
        TableId table =
            new TableId(resultSet.getString(2), resultSet.getString(3), resultSet.getString(4));
        writers.computeIfAbsent(resultSet.getLong(1), ignored -> new HashSet<>()).add(table);
      }
    }
    return writers;
  }

  @Override
  public String writeWatermarkReturningSnapshot(
      Connection connection, String runId, WatermarkToken token) throws SQLException {
    return watermarkTable.writeWatermarkReturningSnapshot(connection, runId, token);
  }

  @Override
  public Duration walSenderTimeout(Connection connection) throws SQLException {
    Objects.requireNonNull(connection, "connection");
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(WAL_SENDER_TIMEOUT_SQL)) {
      if (!resultSet.next()) {
        throw new ProtocolDriftException("PostgreSQL pg_settings has no wal_sender_timeout row");
      }
      String setting = resultSet.getString(1);
      String unit = resultSet.getString(2);
      long value;
      try {
        value = Long.parseLong(setting);
      } catch (NumberFormatException | NullPointerException malformed) {
        throw new ProtocolDriftException(
            "PostgreSQL wal_sender_timeout setting is not an integer: " + setting, malformed);
      }
      if (value < 0) {
        throw new ProtocolDriftException("PostgreSQL wal_sender_timeout is negative: " + setting);
      }
      if ("ms".equals(unit)) {
        return Duration.ofMillis(value);
      }
      if ("s".equals(unit)) {
        return Duration.ofSeconds(value);
      }
      throw new ProtocolDriftException(
          "PostgreSQL wal_sender_timeout uses an unexpected unit: " + unit);
    }
  }

  @Override
  public PostgresLsn currentWalInsertLsn(Connection connection) throws SQLException {
    String text = singleText(connection, CURRENT_WAL_INSERT_LSN_SQL, "pg_current_wal_insert_lsn()");
    try {
      return PostgresLsn.parse(text);
    } catch (RuntimeException malformed) {
      throw new ProtocolDriftException(
          "PostgreSQL pg_current_wal_insert_lsn() returned an unexpected value: " + text, malformed);
    }
  }

  private static String singleText(Connection connection, String sql, String label)
      throws SQLException {
    Objects.requireNonNull(connection, "connection");
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(sql)) {
      if (!resultSet.next()) {
        throw new ProtocolDriftException("PostgreSQL " + label + " returned no row");
      }
      return resultSet.getString(1);
    }
  }
}
