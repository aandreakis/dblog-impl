package io.github.aandreakis.dblog.adapter.mysql.internal;

import io.github.aandreakis.dblog.adapter.mysql.MySqlDialect;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

public final class JdbcMySqlSourceSchemaInspector {
  /**
   * Reads the global settings that {@link MySqlServerCapabilities#requireSupportedLogFeatures}
   * checks. Keys are lower-case variable names; a variable the server does not have is absent.
   */
  public Map<String, String> readLogFeatureSettings(Connection connection) throws SQLException {
    return readLogFeatureSettingsFrom(connection);
  }

  static Map<String, String> readLogFeatureSettingsFrom(Connection connection)
      throws SQLException {
    Objects.requireNonNull(connection, "connection");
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

  public MySqlServerCapabilities readServerCapabilities(Connection connection) throws SQLException {
    Objects.requireNonNull(connection, "connection");

    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(MySqlSql.serverCapabilitiesSql())) {
      if (!resultSet.next()) {
        throw new IllegalStateException("MySQL server capability query did not return a row");
      }
      boolean binaryLoggingEnabled = parseBooleanCapability(resultSet.getObject(1));
      String binlogFormat = resultSet.getString(2);
      String binlogRowImage = resultSet.getString(3);
      boolean gtidEnabled = parseEnabledMode(resultSet.getObject(4));
      int lowerCaseTableNames = resultSet.getInt(5);
      String binlogRowMetadata = resultSet.getString(6);
      return new MySqlServerCapabilities(
          binaryLoggingEnabled,
          binlogFormat,
          binlogRowImage,
          gtidEnabled,
          lowerCaseTableNames,
          binlogRowMetadata);
    }
  }

  /**
   * Reads session-level binlog settings on the caller's connection and fails closed if the session
   * overrides {@code binlog_format} / {@code binlog_row_image} to values other than {@code ROW} /
   * {@code FULL}. This is distinct from the global preflight: the global settings govern what
   * other sessions emit into the binlog; the session settings govern what <em>this</em> connection
   * emits — specifically, DBLog's own watermark write must land as a row event, not a statement
   * event.
   */
  public void requireSessionBinlogSettings(Connection connection) throws SQLException {
    Objects.requireNonNull(connection, "connection");
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(MySqlSql.sessionBinlogSettingsSql())) {
      if (!resultSet.next()) {
        throw new IllegalStateException(
            "MySQL session binlog-settings query did not return a row");
      }
      String sessionBinlogFormat = resultSet.getString(1);
      String sessionBinlogRowImage = resultSet.getString(2);
      if (sessionBinlogFormat == null || !"ROW".equalsIgnoreCase(sessionBinlogFormat.trim())) {
        throw new IllegalStateException(
            "MySQL @@SESSION.binlog_format must be ROW for the runtime connection so DBLog's own"
                + " watermark writes land as row events (set SESSION binlog_format=ROW on this"
                + " connection, e.g. via JDBC URL sessionVariables=binlog_format=ROW), but was "
                + sessionBinlogFormat);
      }
      if (sessionBinlogRowImage == null || !"FULL".equalsIgnoreCase(sessionBinlogRowImage.trim())) {
        throw new IllegalStateException(
            "MySQL @@SESSION.binlog_row_image must be FULL for the runtime connection, but was "
                + sessionBinlogRowImage);
      }
    }
  }

  public List<TableSchema> inspectCapturedSchemas(
      Connection connection,
      String sourceId,
      String databaseName,
      List<String> configuredTables)
      throws SQLException {
    return inspectCapturedSchemas(connection, sourceId, databaseName, configuredTables, 0);
  }

  public List<TableSchema> inspectCapturedSchemas(
      Connection connection,
      String sourceId,
      String databaseName,
      List<String> configuredTables,
      int lowerCaseTableNames)
      throws SQLException {
    Objects.requireNonNull(connection, "connection");
    requireNonBlank(sourceId, "sourceId");
    requireNonBlank(databaseName, "databaseName");
    Objects.requireNonNull(configuredTables, "configuredTables");
    validateLowerCaseTableNames(lowerCaseTableNames);

    boolean caseInsensitive = lowerCaseTableNames != 0;
    List<TableSchema> capturedSchemas = new ArrayList<>(configuredTables.size());
    for (String configuredTable : configuredTables) {
      String[] parts = parseQualifiedTable(configuredTable);
      if (!databaseNameMatches(databaseName, parts[0], caseInsensitive)) {
        throw new IllegalArgumentException(
            "Configured MySQL table does not belong to runtime database "
                + databaseName
                + " under lower_case_table_names="
                + lowerCaseTableNames
                + ": "
                + configuredTable);
      }
      String resolvedDatabase = caseInsensitive ? databaseName : parts[0];
      TableSchema schema =
          readTableSchema(connection, new TableId(sourceId, resolvedDatabase, parts[1]));
      if (schema == null) {
        throw new IllegalStateException(
            "MySQL table not found while reading captured-table schema: " + configuredTable);
      }
      capturedSchemas.add(schema);
    }
    ensureNoDuplicateDisplayNames(capturedSchemas, caseInsensitive);
    return List.copyOf(capturedSchemas);
  }

  static void validateConfiguredTableDatabaseCasing(
      String databaseName, List<String> configuredTables, int lowerCaseTableNames) {
    requireNonBlank(databaseName, "databaseName");
    Objects.requireNonNull(configuredTables, "configuredTables");
    validateLowerCaseTableNames(lowerCaseTableNames);
    boolean caseInsensitive = lowerCaseTableNames != 0;
    for (String configuredTable : configuredTables) {
      String[] parts = parseQualifiedTable(configuredTable);
      if (!databaseNameMatches(databaseName, parts[0], caseInsensitive)) {
        throw new IllegalArgumentException(
            "Configured MySQL table does not belong to runtime database "
                + databaseName
                + " under lower_case_table_names="
                + lowerCaseTableNames
                + ": "
                + configuredTable);
      }
    }
  }

  static void validateContractSchemaDatabaseCasing(
      String databaseName, List<TableSchema> contractSchemas, int lowerCaseTableNames) {
    requireNonBlank(databaseName, "databaseName");
    Objects.requireNonNull(contractSchemas, "contractSchemas");
    validateLowerCaseTableNames(lowerCaseTableNames);
    boolean caseInsensitive = lowerCaseTableNames != 0;
    for (TableSchema schema : contractSchemas) {
      String schemaDatabase = schema.tableId().schemaName();
      if (!databaseNameMatches(databaseName, schemaDatabase, caseInsensitive)) {
        throw new IllegalArgumentException(
            "Contract MySQL table schema does not belong to runtime database "
                + databaseName
                + " under lower_case_table_names="
                + lowerCaseTableNames
                + ": "
                + schema.tableId().displayName());
      }
    }
  }

  private static void validateLowerCaseTableNames(int lowerCaseTableNames) {
    if (lowerCaseTableNames < 0 || lowerCaseTableNames > 2) {
      throw new IllegalArgumentException("lowerCaseTableNames must be in the range 0..2");
    }
  }

  private static boolean databaseNameMatches(
      String runtimeDatabase, String configuredDatabase, boolean caseInsensitive) {
    return caseInsensitive
        ? runtimeDatabase.equalsIgnoreCase(configuredDatabase)
        : runtimeDatabase.equals(configuredDatabase);
  }

  public TableSchema readTableSchema(Connection connection, TableId tableId) throws SQLException {
    Objects.requireNonNull(connection, "connection");
    Objects.requireNonNull(tableId, "tableId");

    try (PreparedStatement statement = connection.prepareStatement(MySqlSql.capturedTableColumnsSql())) {
      statement.setString(1, tableId.schemaName());
      statement.setString(2, tableId.tableName());
      try (ResultSet resultSet = statement.executeQuery()) {
        List<ColumnDefinition> columns = new ArrayList<>();
        while (resultSet.next()) {
          String columnName = resultSet.getString(1);
          String dataType = resultSet.getString(2);
          String columnType = resultSet.getString(3);
          boolean nullable = "YES".equalsIgnoreCase(resultSet.getString(4));
          int primaryKeyOrdinal = resultSet.getInt(5);
          boolean primaryKey = primaryKeyOrdinal > 0;
          NeutralColumnType neutralType = MySqlDialect.INSTANCE.neutralType(dataType, columnType);
          if (primaryKey) {
            requireSupportedPrimaryKeyType(tableId, columnName, dataType, columnType, neutralType);
          }
          columns.add(
              new ColumnDefinition(
                  columnName,
                  MySqlDialect.INSTANCE.canonicalSourceType(dataType, columnType),
                  neutralType,
                  primaryKey,
                  primaryKeyOrdinal,
                  nullable));
        }
        if (columns.isEmpty()) {
          return null;
        }
        return TableSchema.create(tableId, columns, Instant.now());
      }
    }
  }

  /**
   * Fails closed on primary-key column types the keyset chunk walk cannot bound correctly.
   * {@code FLOAT} keys are bound as their shortest decimal form, which MySQL compares against the
   * widened stored value, so {@code id > ?} can keep selecting the same row. Signed {@code
   * TINYINT(1)} (and {@code BOOL}/{@code BOOLEAN}) maps to the neutral BOOLEAN type, which
   * collapses every non-zero key to {@code true}.
   */
  private static void requireSupportedPrimaryKeyType(
      TableId tableId,
      String columnName,
      String dataType,
      String columnType,
      NeutralColumnType neutralType) {
    String normalizedDataType = dataType == null ? "" : normalize(dataType);
    String declaredType = columnType == null || columnType.isBlank() ? dataType : columnType;
    if ("float".equals(normalizedDataType)) {
      throw new IllegalStateException(
          "MySQL table "
              + tableId.displayName()
              + " uses single-precision column '"
              + columnName
              + "' ("
              + declaredType
              + ") in its primary key. FLOAT keys cannot be bounded exactly by the keyset chunk"
              + " walk, so tables with FLOAT primary-key columns cannot be captured; change the"
              + " key column to DOUBLE, DECIMAL or an integer type.");
    }
    if (neutralType == NeutralColumnType.BOOLEAN
        && ("tinyint".equals(normalizedDataType)
            || "bool".equals(normalizedDataType)
            || "boolean".equals(normalizedDataType))) {
      throw new IllegalStateException(
          "MySQL table "
              + tableId.displayName()
              + " uses column '"
              + columnName
              + "' ("
              + declaredType
              + ") in its primary key. Signed TINYINT(1) and BOOL/BOOLEAN columns are read as"
              + " BOOLEAN, which maps every non-zero key to true, so tables with such primary-key"
              + " columns cannot be captured; change the key column to TINYINT, TINYINT UNSIGNED"
              + " or another integer type.");
    }
  }

  private static void ensureNoDuplicateDisplayNames(
      List<TableSchema> schemas, boolean caseInsensitive) {
    LinkedHashSet<String> displayNames = new LinkedHashSet<>();
    for (TableSchema schema : schemas) {
      String displayName = schema.tableId().displayName();
      String key = caseInsensitive ? displayName.toLowerCase(Locale.ROOT) : displayName;
      if (!displayNames.add(key)) {
        throw new IllegalArgumentException(
            "MySQL configured captured tables contain a duplicate: " + displayName);
      }
    }
  }

  private static String[] parseQualifiedTable(String configuredTable) {
    String normalized = requireNonBlank(configuredTable, "configuredTable");
    String[] parts = normalized.split("\\.", 2);
    if (parts.length != 2 || parts[0].isBlank() || parts[1].isBlank()) {
      throw new IllegalArgumentException(
          "MySQL configured tables must use adapter-native two-part names such as schema.table");
    }
    return new String[] {
      parts[0].trim(),
      parts[1].trim()
    };
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value.trim();
  }

  private static boolean parseBooleanCapability(Object value) {
    if (value == null) {
      return false;
    }
    if (value instanceof Number number) {
      return number.longValue() != 0L;
    }
    String normalized = normalize(String.valueOf(value));
    return "1".equals(normalized)
        || "on".equals(normalized)
        || "yes".equals(normalized)
        || "true".equals(normalized);
  }

  private static boolean parseEnabledMode(Object value) {
    if (value == null) {
      return false;
    }
    String normalized = normalize(String.valueOf(value));
    return "on".equals(normalized)
        || "1".equals(normalized)
        || "yes".equals(normalized)
        || "true".equals(normalized);
  }

  private static String normalize(String value) {
    Objects.requireNonNull(value, "value");
    return value.trim().toLowerCase(Locale.ROOT);
  }
}
