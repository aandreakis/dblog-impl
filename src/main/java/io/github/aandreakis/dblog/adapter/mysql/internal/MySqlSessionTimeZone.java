package io.github.aandreakis.dblog.adapter.mysql.internal;

import io.github.aandreakis.dblog.adapter.api.AdapterConnectionSupport;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.mysql.MySqlDialect;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.Objects;

/**
 * Pins MySQL SQL sessions to UTC so JDBC {@code TIMESTAMP} reads and binds align with the binlog
 * epoch representation regardless of server or client JVM time zones.
 */
public final class MySqlSessionTimeZone {
  public static final String SET_SESSION_UTC_SQL = "SET SESSION time_zone = '+00:00'";

  private MySqlSessionTimeZone() {}

  public static Connection openUtcSqlConnection(RelationalSourceConfig config) throws SQLException {
    Connection connection =
        AdapterConnectionSupport.openConfiguredSqlConnection(config, MySqlDialect.DISPLAY_NAME);
    try {
      pinSessionToUtcIfMysql(connection);
      return connection;
    } catch (SQLException | RuntimeException | Error failure) {
      try {
        connection.close();
      } catch (Exception closeFailure) {
        failure.addSuppressed(closeFailure);
      }
      throw failure;
    }
  }

  public static void pinSessionToUtcIfMysql(Connection connection) throws SQLException {
    Objects.requireNonNull(connection, "connection");
    if (!isMysqlConnection(connection)) {
      return;
    }
    try (Statement statement = connection.createStatement()) {
      statement.execute(SET_SESSION_UTC_SQL);
    }
  }

  static boolean isMysqlConnection(Connection connection) throws SQLException {
    DatabaseMetaData metaData = connection.getMetaData();
    if (metaData == null) {
      return false;
    }
    String url = metaData.getURL();
    if (url != null && url.toLowerCase(Locale.ROOT).startsWith("jdbc:mysql:")) {
      return true;
    }
    String productName = metaData.getDatabaseProductName();
    return productName != null && productName.toLowerCase(Locale.ROOT).contains("mysql");
  }
}
