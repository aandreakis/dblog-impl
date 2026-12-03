package io.github.aandreakis.dblog.adapter.mysql.internal;

import io.github.aandreakis.dblog.DbLogRuntimeException;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfigValidator;
import io.github.aandreakis.dblog.adapter.api.SourcePreflight;
import io.github.aandreakis.dblog.adapter.mysql.MySqlDialect;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * MySQL implementation of {@link SourcePreflight}. Validates the narrow MySQL server
 * capabilities required for streaming (binary logging enabled, {@code binlog_format=ROW},
 * {@code binlog_row_image=FULL}) by reading {@code @@GLOBAL} state through a short-lived
 * JDBC connection, and refuses settings whose binlog events the log path does not decode
 * (transaction compression, partial JSON updates, tagged GTIDs).
 *
 * <p>MySQL preflight does not need the contract schemas — capability requirements are
 * database-wide. The parameter is accepted to honor the {@link SourcePreflight} contract.
 */
public final class MySqlSourcePreflight implements SourcePreflight {
  private final JdbcMySqlSourceSchemaInspector schemaInspector;
  private final Function<RelationalSourceConfig, Connection> connectionFactory;

  public MySqlSourcePreflight() {
    this(new JdbcMySqlSourceSchemaInspector(), MySqlSourcePreflight::openConnection);
  }

  public MySqlSourcePreflight(
      JdbcMySqlSourceSchemaInspector schemaInspector,
      Function<RelationalSourceConfig, Connection> connectionFactory) {
    this.schemaInspector = Objects.requireNonNull(schemaInspector, "schemaInspector");
    this.connectionFactory = Objects.requireNonNull(connectionFactory, "connectionFactory");
  }

  @Override
  public void ensure(RelationalSourceConfig config, List<TableSchema> contractSchemas) {
    Objects.requireNonNull(config, "config");
    Objects.requireNonNull(contractSchemas, "contractSchemas");
    try (Connection connection = connectionFactory.apply(config)) {
      MySqlServerCapabilities capabilities = schemaInspector.readServerCapabilities(connection);
      capabilities.requireStreamingPrerequisites();
      capabilities.requireSupportedLogFeatures(readLogFeatureSettings(connection));
      String jdbcDatabase =
          RelationalSourceConfigValidator.databaseNameFromJdbcUrl(
              config.jdbcUrl(), MySqlDialect.JDBC_PREFIX, MySqlDialect.DISPLAY_NAME);
      String effectiveDatabase =
          config.databaseName() == null ? jdbcDatabase : config.databaseName();
      JdbcMySqlSourceSchemaInspector.validateConfiguredTableDatabaseCasing(
          effectiveDatabase, config.capturedTables(), capabilities.lowerCaseTableNames());
      JdbcMySqlSourceSchemaInspector.validateContractSchemaDatabaseCasing(
          effectiveDatabase, contractSchemas, capabilities.lowerCaseTableNames());
    } catch (SQLException failure) {
      throw new DbLogRuntimeException(failure);
    }
  }

  static Map<String, String> readLogFeatureSettings(Connection connection) throws SQLException {
    Map<String, String> settings = new HashMap<>();
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(MySqlSql.logFeatureSettingsSql())) {
      while (resultSet.next()) {
        String name = resultSet.getString(1);
        if (name != null) {
          settings.put(name.trim().toLowerCase(Locale.ROOT), resultSet.getString(2));
        }
      }
    }
    return settings;
  }

  private static Connection openConnection(RelationalSourceConfig config) {
    try {
      return MySqlSessionTimeZone.openUtcSqlConnection(config);
    } catch (SQLException failure) {
      throw new DbLogRuntimeException(failure);
    }
  }
}
