package io.github.aandreakis.dblog.adapter.mysql.internal;

import io.github.aandreakis.dblog.adapter.api.HeartbeatMetadataWriter;
import io.github.aandreakis.dblog.adapter.api.OpenedSourceRuntime;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfigValidator;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException;
import io.github.aandreakis.dblog.adapter.api.WatermarkMetadataWriter;
import io.github.aandreakis.dblog.adapter.mysql.MySqlBinlogTransaction;
import io.github.aandreakis.dblog.adapter.mysql.MySqlDialect;
import io.github.aandreakis.dblog.adapter.mysql.MySqlLiveStreamingRuntime;
import io.github.aandreakis.dblog.adapter.mysql.MySqlSourceCheckpointStore;
import io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.tap.Tap;
import java.net.URI;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Builds the first real stream-fed MySQL runtime path. */
public final class MySqlLiveRuntimeFactory {
  private static final String GTID_AVAILABILITY_SQL =
      "SELECT @@GLOBAL.gtid_purged, GTID_SUBSET(@@GLOBAL.gtid_purged, ?),"
          + " @@GLOBAL.gtid_executed, GTID_SUBSET(?, @@GLOBAL.gtid_executed)";

  private final JdbcMySqlSourceSchemaInspector schemaInspector;
  private final MySqlBinlogStreamFactory streamFactory;

  public MySqlLiveRuntimeFactory() {
    this(new JdbcMySqlSourceSchemaInspector(), new JdbcMySqlBinlogStreamFactory());
  }

  public MySqlLiveRuntimeFactory(MySqlBinlogStreamFactory streamFactory) {
    this(new JdbcMySqlSourceSchemaInspector(), streamFactory);
  }

  MySqlLiveRuntimeFactory(
      JdbcMySqlSourceSchemaInspector schemaInspector, MySqlBinlogStreamFactory streamFactory) {
    this.schemaInspector = Objects.requireNonNull(schemaInspector, "schemaInspector");
    this.streamFactory = Objects.requireNonNull(streamFactory, "streamFactory");
  }

  public OpenedSourceRuntime<MySqlBinlogTransaction> open(
      RelationalSourceConfig config,
      Connection sqlConnection,
      List<TableSchema> contractSchemas,
      SourceChunkReader chunkReader,
      WatermarkMetadataWriter watermarkWriter,
      HeartbeatMetadataWriter heartbeatWriter,
      MySqlSourceCheckpointStore checkpointStore,
      Tap tap)
      throws Exception {
    Objects.requireNonNull(config, "config");
    Objects.requireNonNull(sqlConnection, "sqlConnection");
    Objects.requireNonNull(contractSchemas, "contractSchemas");
    Objects.requireNonNull(chunkReader, "chunkReader");
    Objects.requireNonNull(watermarkWriter, "watermarkWriter");
    Objects.requireNonNull(heartbeatWriter, "heartbeatWriter");
    Objects.requireNonNull(checkpointStore, "checkpointStore");
    Objects.requireNonNull(tap, "tap");

    MySqlSessionTimeZone.pinSessionToUtcIfMysql(sqlConnection);

    String databaseName =
        config.databaseName() == null
            ? RelationalSourceConfigValidator.databaseNameFromJdbcUrl(
                config.jdbcUrl(), MySqlDialect.JDBC_PREFIX, MySqlDialect.DISPLAY_NAME)
            : config.databaseName();
    MySqlServerCapabilities capabilities = schemaInspector.readServerCapabilities(sqlConnection);
    capabilities.requireStreamingPrerequisites();
    // The same refusal the startup-check preflight gives: transaction compression, partial JSON
    // and tagged GTIDs put events in the binlog that the log path cannot decode.
    capabilities.requireSupportedLogFeatures(schemaInspector.readLogFeatureSettings(sqlConnection));
    JdbcMySqlSourceSchemaInspector.validateConfiguredTableDatabaseCasing(
        databaseName, config.capturedTables(), capabilities.lowerCaseTableNames());
    JdbcMySqlSourceSchemaInspector.validateContractSchemaDatabaseCasing(
        databaseName, contractSchemas, capabilities.lowerCaseTableNames());
    // Global settings cover user DML; session settings cover DBLog's own watermark writes. Both
    // must agree that row-shaped events reach the binlog.
    schemaInspector.requireSessionBinlogSettings(sqlConnection);
    HostPort hostPort = parseHostPort(config.jdbcUrl());
    MySqlSourcePosition loadedCheckpoint = checkpointStore.load(config.sourceId()).orElse(null);
    MySqlSourcePosition bootstrapResume =
        checkpointStore.loadBootstrapResumePosition(config.sourceId()).orElse(null);
    MySqlSourcePosition startPosition = loadedCheckpoint == null ? bootstrapResume : loadedCheckpoint;
    // The server check above sees only the server's GTID sets; a persisted position with a tag
    // would make the binlog client throw NumberFormatException when the stream opens.
    if (startPosition != null
        && MySqlServerCapabilities.containsTaggedGtid(startPosition.gtidSet())) {
      throw new IllegalStateException(
          "MySQL stored resume position for source "
              + config.sourceId()
              + " contains a tagged GTID (<uuid>:<tag>:<interval>, MySQL 8.4+); tagged GTIDs are"
              + " not supported by the current MySQL adapter slice, which cannot resume from a"
              + " GTID set that contains a tag. Reset the source's stored state and run a fresh"
              + " dump. gtidSet="
              + startPosition.gtidSet());
    }
    validateStartPositionAvailability(sqlConnection, startPosition, config.sourceId(), checkpointStore);
    if (startPosition == null) {
      startPosition = currentBinaryLogStatus(sqlConnection);
    }
    boolean useGtidResume = startPosition != null && startPosition.gtidSet() != null;

    MySqlBinlogStreamRequest streamRequest =
        new MySqlBinlogStreamRequest(
            hostPort.host(),
            hostPort.port(),
            databaseName,
            config.username(),
            config.password(),
            longOption(config.options(), "mysql.serverId", 223344L),
            startPosition,
            useGtidResume,
            durationOption(config.options(), "mysql.connectTimeout", Duration.ofSeconds(5)),
            durationOption(config.options(), "mysql.heartbeatInterval", Duration.ofSeconds(5)),
            durationOption(config.options(), "mysql.keepAliveInterval", Duration.ofSeconds(300)),
            durationOption(config.options(), "mysql.netWriteTimeout", Duration.ofMinutes(10)),
            intOption(config.options(), "mysql.sourceEventQueueCapacity", 50_000));

    MySqlBinlogStream stream;
    try {
      stream = streamFactory.open(streamRequest);
    } catch (SourceRequiresFullDumpException ex) {
      persistFullDumpSignalAsSuppressed(checkpointStore, config.sourceId(), ex);
      throw ex;
    }
    try {
      if (bootstrapResume == null && loadedCheckpoint == null) {
        stream.initialConnectedPosition()
            .ifPresent(position -> checkpointStore.saveBootstrapResumePosition(config.sourceId(), position));
      }
      String runId = UUID.randomUUID().toString();
      String sourceStreamId = "mysql-binlog";
      MySqlBinlogSession binlogSession =
          new MySqlBinlogSession(
              runId,
              sourceStreamId,
              config.sourceId(),
              contractSchemas,
              stream,
              capabilities.lowerCaseTableNames());
      MySqlTransactionStreamingSession session =
          new MySqlTransactionStreamingSession(
              config.sourceId(), contractSchemas, binlogSession, checkpointStore);
      return new OpenedSourceRuntime<>(
          new MySqlLiveStreamingRuntime(
              runId,
              sqlConnection,
              config.sourceId(),
              sourceStreamId,
              checkpointStore,
              watermarkWriter,
              heartbeatWriter,
              session,
              tap),
          chunkReader,
          loadedCheckpoint == null ? null : loadedCheckpoint.displayValue());
    } catch (Throwable failure) {
      try {
        stream.close();
      } catch (Exception closeFailure) {
        failure.addSuppressed(closeFailure);
      }
      throw failure;
    }
  }

  private static HostPort parseHostPort(String jdbcUrl) {
    String raw = jdbcUrl.substring(MySqlDialect.JDBC_PREFIX.length());
    int paramsIndex = raw.indexOf('?');
    if (paramsIndex >= 0) {
      raw = raw.substring(0, paramsIndex);
    }
    URI uri = URI.create("mysql://" + raw);
    String host = uri.getHost();
    int port = uri.getPort() > 0 ? uri.getPort() : 3306;
    if (host == null || host.isBlank()) {
      throw new IllegalArgumentException("MySQL JDBC URL host could not be parsed: " + jdbcUrl);
    }
    return new HostPort(host, port);
  }

  private static long longOption(Map<String, String> options, String key, long defaultValue) {
    String raw = options.get(key);
    if (raw == null || raw.isBlank()) {
      return defaultValue;
    }
    return Long.parseLong(raw.trim());
  }

  private static int intOption(Map<String, String> options, String key, int defaultValue) {
    String raw = options.get(key);
    if (raw == null || raw.isBlank()) {
      return defaultValue;
    }
    return Integer.parseInt(raw.trim());
  }

  private static Duration durationOption(
      Map<String, String> options, String key, Duration defaultValue) {
    String raw = options.get(key);
    if (raw == null || raw.isBlank()) {
      return defaultValue;
    }
    return Duration.parse(raw.trim());
  }

  private static final int MYSQL_ERR_PARSE_ERROR = 1064;
  private static final int MYSQL_ERR_UNKNOWN_COM_ERROR = 1047;
  private static final int MYSQL_ERR_NOT_SUPPORTED_YET = 1235;

  private static MySqlSourcePosition currentBinaryLogStatus(Connection sqlConnection)
      throws SQLException {
    Objects.requireNonNull(sqlConnection, "sqlConnection");
    try (Statement statement = sqlConnection.createStatement()) {
      try (ResultSet resultSet = statement.executeQuery("SHOW BINARY LOG STATUS")) {
        if (resultSet.next()) {
          return sourcePositionFromStatusRow(
              resultSet.getString(1), resultSet.getLong(2), resultSet.getString(5));
        }
        return null;
      } catch (SQLException ex) {
        if (!isUnsupportedBinaryLogStatusSyntax(ex)) {
          throw ex;
        }
      }
      try (ResultSet resultSet = statement.executeQuery("SHOW MASTER STATUS")) {
        if (resultSet.next()) {
          return sourcePositionFromStatusRow(
              resultSet.getString(1), resultSet.getLong(2), resultSet.getString(5));
        }
      }
    }
    return null;
  }

  private static boolean isUnsupportedBinaryLogStatusSyntax(SQLException ex) {
    SQLException current = ex;
    while (current != null) {
      int errorCode = current.getErrorCode();
      if (errorCode == MYSQL_ERR_PARSE_ERROR
          || errorCode == MYSQL_ERR_UNKNOWN_COM_ERROR
          || errorCode == MYSQL_ERR_NOT_SUPPORTED_YET) {
        return true;
      }
      if (errorCode == 0) {
        String message = current.getMessage();
        if (message != null) {
          String lower = message.toLowerCase(Locale.ROOT);
          if (!lower.contains("access denied")
              && !lower.contains("privilege")
              && !lower.contains("permission")
              && (lower.contains("syntax")
                  || lower.contains("unknown command")
                  || lower.contains("not supported"))) {
            return true;
          }
        }
      }
      current = current.getNextException();
    }
    return false;
  }

  private static MySqlSourcePosition sourcePositionFromStatusRow(
      String file, long position, String executedGtidSet) {
    return new MySqlSourcePosition(
        file,
        position,
        executedGtidSet == null || executedGtidSet.isBlank() ? null : executedGtidSet);
  }

  private static void validateStartPositionAvailability(
      Connection sqlConnection,
      MySqlSourcePosition startPosition,
      String sourceId,
      MySqlSourceCheckpointStore checkpointStore)
      throws SQLException {
    if (startPosition == null) {
      return;
    }
    if (startPosition.gtidSet() != null) {
      validateGtidPurgedAvailability(sqlConnection, startPosition, sourceId, checkpointStore);
      return;
    }
    try (Statement statement = sqlConnection.createStatement();
        ResultSet resultSet = statement.executeQuery("SHOW BINARY LOGS")) {
      while (resultSet.next()) {
        if (startPosition.binlogFilename().equals(resultSet.getString(1))) {
          return;
        }
      }
    }
    String reason =
        "MySQL binlog history no longer contains required checkpoint file "
            + startPosition.binlogFilename()
            + "; full dump required because data loss was detected";
    checkpointStore.saveFullDumpRequiredSignal(sourceId, null, reason);
    throw SourceRequiresFullDumpException.sourceLevel(reason);
  }

  private static void validateGtidPurgedAvailability(
      Connection sqlConnection,
      MySqlSourcePosition startPosition,
      String sourceId,
      MySqlSourceCheckpointStore checkpointStore)
      throws SQLException {
    try (PreparedStatement statement = sqlConnection.prepareStatement(GTID_AVAILABILITY_SQL)) {
      statement.setString(1, startPosition.gtidSet());
      statement.setString(2, startPosition.gtidSet());
      try (ResultSet resultSet = statement.executeQuery()) {
        if (!resultSet.next()) {
          return;
        }
        String gtidPurged = resultSet.getString(1);
        Object subsetValue = resultSet.getObject(2);
        if (gtidPurged != null && !gtidPurged.isBlank() && !isTruthyGtidSubset(subsetValue)) {
          String reason =
              "MySQL gtid_purged ("
                  + gtidPurged
                  + ") is not a subset of required checkpoint GTID set ("
                  + startPosition.gtidSet()
                  + "), full dump required because required binlog history was purged";
          checkpointStore.saveFullDumpRequiredSignal(sourceId, null, reason);
          throw SourceRequiresFullDumpException.sourceLevel(reason);
        }
        String gtidExecuted = resultSet.getString(3);
        Object checkpointSubsetOfExecuted = resultSet.getObject(4);
        if (!isTruthyGtidSubset(checkpointSubsetOfExecuted)) {
          String reason =
              "MySQL checkpoint GTID set ("
                  + startPosition.gtidSet()
                  + ") is not a subset of server gtid_executed ("
                  + (gtidExecuted == null ? "" : gtidExecuted)
                  + "), full dump required because the server is missing checkpointed transactions";
          checkpointStore.saveFullDumpRequiredSignal(sourceId, null, reason);
          throw SourceRequiresFullDumpException.sourceLevel(reason);
        }
      }
    }
  }

  private static boolean isTruthyGtidSubset(Object value) {
    if (value instanceof Boolean bool) {
      return bool;
    }
    if (value instanceof Number number) {
      return number.longValue() != 0L;
    }
    if (value instanceof String text) {
      String trimmed = text.trim();
      return "1".equals(trimmed) || "true".equalsIgnoreCase(trimmed);
    }
    return false;
  }

  private static void persistFullDumpSignalAsSuppressed(
      MySqlSourceCheckpointStore checkpointStore,
      String sourceId,
      SourceRequiresFullDumpException ex) {
    try {
      checkpointStore.saveFullDumpRequiredSignal(sourceId, ex.tableId(), ex.getMessage());
    } catch (RuntimeException | Error saveFailure) {
      ex.addSuppressed(saveFailure);
    }
  }

  private record HostPort(String host, int port) {}
}
