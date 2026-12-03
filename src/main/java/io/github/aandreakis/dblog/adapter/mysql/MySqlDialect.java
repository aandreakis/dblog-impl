package io.github.aandreakis.dblog.adapter.mysql;

import io.github.aandreakis.dblog.adapter.api.RawColumnMetadata;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfigValidator;
import io.github.aandreakis.dblog.adapter.api.SourceDialect;
import io.github.aandreakis.dblog.adapter.api.TableNamingPolicy;
import io.github.aandreakis.dblog.adapter.api.ValueDecoder;
import io.github.aandreakis.dblog.adapter.mysql.internal.MySqlValueDecoder;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.OptionalInt;

/** MySQL implementation of the {@link SourceDialect} port. */
public final class MySqlDialect implements SourceDialect {
  public static final MySqlDialect INSTANCE = new MySqlDialect();

  public static final String JDBC_PREFIX = "jdbc:mysql://";
  public static final String DISPLAY_NAME = "MySQL";

  private MySqlDialect() {}

  @Override
  public String key() {
    return "mysql";
  }

  @Override
  public String displayName() {
    return DISPLAY_NAME;
  }

  @Override
  public String jdbcUrlPrefix() {
    return JDBC_PREFIX;
  }

  @Override
  public TableNamingPolicy tableNamingPolicy() {
    return TableNamingPolicy.TWO_PART_DATABASE_TABLE;
  }

  @Override
  public void validateNativeConfig(RelationalSourceConfig config) {
    RelationalSourceConfigValidator.requireJdbcPrefix(config, JDBC_PREFIX, DISPLAY_NAME);
    RelationalSourceConfigValidator.requireTablePartCount(
        config, requiredTableNameParts(), DISPLAY_NAME);
    requireMySqlDatabaseConsistency(config);
  }

  @Override
  public NeutralColumnType neutralType(RawColumnMetadata column) {
    return neutralType(column.dataType(), column.columnType());
  }

  @Override
  public String canonicalSourceType(RawColumnMetadata column) {
    return canonicalSourceType(column.dataType(), column.columnType());
  }

  @Override
  public ValueDecoder valueDecoder() {
    return MySqlValueDecoder.INSTANCE;
  }

  public NeutralColumnType neutralType(String dataType, String columnType) {
    String normalized = normalize(dataType);
    String normalizedColumnType =
        normalize(columnType == null || columnType.isBlank() ? dataType : columnType);
    return switch (normalized) {
      case "bool", "boolean" -> NeutralColumnType.BOOLEAN;
      case "tinyint" ->
          declaredTypeWidth(normalizedColumnType, "tinyint").orElse(-1) == 1
                  && !normalizedColumnType.contains("unsigned")
                  && !normalizedColumnType.contains("zerofill")
              ? NeutralColumnType.BOOLEAN
              : NeutralColumnType.INTEGER;
      case "bit" ->
          declaredTypeWidth(normalizedColumnType, "bit").orElse(-1) == 1
              ? NeutralColumnType.BOOLEAN
              : NeutralColumnType.BINARY;
      case "smallint", "mediumint", "int", "integer", "bigint", "year" ->
          NeutralColumnType.INTEGER;
      case "float", "double", "real" -> NeutralColumnType.FLOAT;
      case "decimal", "numeric" -> NeutralColumnType.DECIMAL;
      case "char", "varchar", "text", "tinytext", "mediumtext", "longtext" ->
          NeutralColumnType.STRING;
      case "enum", "set" -> NeutralColumnType.ENUM_STRING;
      case "binary", "varbinary", "blob", "tinyblob", "mediumblob", "longblob" ->
          NeutralColumnType.BINARY;
      case "json" -> NeutralColumnType.JSON;
      case "date" -> NeutralColumnType.DATE;
      case "time" -> NeutralColumnType.TIME;
      case "datetime", "timestamp" -> NeutralColumnType.TIMESTAMP;
      case "uuid" -> NeutralColumnType.UUID;
      default -> NeutralColumnType.UNSUPPORTED;
    };
  }

  public String canonicalSourceType(String dataType, String columnType) {
    String normalizedType = normalize(dataType);
    if ("enum".equals(normalizedType) || "set".equals(normalizedType)) {
      return canonicalEnumOrSetSourceType(normalizedType, columnType);
    }
    String raw = normalize(columnType == null || columnType.isBlank() ? dataType : columnType);

    return switch (normalizedType) {
      case "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "year" ->
          canonicalIntegerLikeSourceType(normalizedType, raw);
      default -> raw;
    };
  }

  /**
   * Parses the declared numeric width from a MySQL {@code baseType(n)} column type (for example
   * {@code bit(16)} or {@code tinyint(1) unsigned}), requiring exact parenthesized digits.
   */
  public static OptionalInt declaredTypeWidth(String columnType, String baseType) {
    if (columnType == null || baseType == null) {
      return OptionalInt.empty();
    }
    String normalizedColumn = columnType.trim().toLowerCase(Locale.ROOT);
    String normalizedBase = baseType.trim().toLowerCase(Locale.ROOT);
    if (normalizedBase.isEmpty() || !normalizedColumn.startsWith(normalizedBase)) {
      return OptionalInt.empty();
    }
    int index = normalizedBase.length();
    int length = normalizedColumn.length();
    while (index < length && Character.isWhitespace(normalizedColumn.charAt(index))) {
      index++;
    }
    if (index >= length || normalizedColumn.charAt(index) != '(') {
      return OptionalInt.empty();
    }
    index++;
    while (index < length && Character.isWhitespace(normalizedColumn.charAt(index))) {
      index++;
    }
    int digitsStart = index;
    while (index < length && Character.isDigit(normalizedColumn.charAt(index))) {
      index++;
    }
    int digitsEnd = index;
    if (digitsStart == digitsEnd) {
      return OptionalInt.empty();
    }
    while (index < length && Character.isWhitespace(normalizedColumn.charAt(index))) {
      index++;
    }
    if (index >= length || normalizedColumn.charAt(index) != ')') {
      return OptionalInt.empty();
    }
    index++;
    if (index < length && !Character.isWhitespace(normalizedColumn.charAt(index))) {
      return OptionalInt.empty();
    }
    try {
      return OptionalInt.of(Integer.parseInt(normalizedColumn.substring(digitsStart, digitsEnd)));
    } catch (NumberFormatException ignored) {
      return OptionalInt.empty();
    }
  }

  public static OptionalInt bitWidth(String sourceType) {
    return declaredTypeWidth(sourceType, "bit");
  }

  private static String canonicalEnumOrSetSourceType(String normalizedType, String columnType) {
    if (columnType == null || columnType.isBlank()) {
      return normalizedType;
    }
    String trimmed = columnType.trim();
    int openParen = trimmed.indexOf('(');
    if (openParen < 0) {
      return trimmed.toLowerCase(Locale.ROOT);
    }
    String prefix = trimmed.substring(0, openParen).trim().toLowerCase(Locale.ROOT);
    if (!normalizedType.equals(prefix)) {
      return trimmed;
    }
    // Preserve exact member label casing inside ENUM(...)/SET(...) so live binlog decoding can
    // fall back to schema metadata when binlog_row_metadata=MINIMAL omits label arrays.
    return normalizedType + trimmed.substring(openParen);
  }

  private static String canonicalIntegerLikeSourceType(String normalizedType, String raw) {
    String baseType = "integer".equals(normalizedType) ? "int" : normalizedType;
    StringBuilder canonical = new StringBuilder(baseType);
    if (raw.contains(" unsigned")) {
      canonical.append(" unsigned");
    }
    if (raw.contains(" zerofill")) {
      canonical.append(" zerofill");
    }
    return canonical.toString();
  }

  private static String normalize(String value) {
    Objects.requireNonNull(value, "value");
    return value.trim().toLowerCase(Locale.ROOT);
  }

  private static void requireMySqlDatabaseConsistency(RelationalSourceConfig config) {
    String jdbcDatabase =
        RelationalSourceConfigValidator.databaseNameFromJdbcUrl(
            config.jdbcUrl(), JDBC_PREFIX, DISPLAY_NAME);
    String effectiveDatabase =
        config.databaseName() == null ? jdbcDatabase : config.databaseName();
    if (!jdbcDatabase.equals(effectiveDatabase)) {
      throw new IllegalArgumentException(
          "Configured MySQL database does not match JDBC URL database. jdbcUrl="
              + jdbcDatabase
              + " configured="
              + effectiveDatabase);
    }
    List<String> namespaces =
        config.capturedTables().stream()
            .map(table -> table.split("\\.", 2)[0].trim().toLowerCase(Locale.ROOT))
            .distinct()
            .toList();
    if (namespaces.size() != 1
        || !namespaces.getFirst().equals(effectiveDatabase.toLowerCase(Locale.ROOT))) {
      throw new IllegalArgumentException(
          "MySQL capturedTables must all belong to the configured database " + effectiveDatabase);
    }
  }
}
