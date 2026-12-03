package io.github.aandreakis.dblog.adapter.mysql.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.adapter.mysql.MySqlSourceCheckpointStore;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MySqlLiveRuntimeFactoryTests {
  @TempDir Path tempDir;

  @Test
  void buildsStreamRequestFromConfigAndPersistsBootstrapResumePositionWhenAbsent()
      throws Exception {
    AtomicReference<MySqlBinlogStreamRequest> capturedRequest = new AtomicReference<>();
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              capturedRequest.set(request);
              return new MySqlBinlogStream() {
                @Override
                public java.util.Optional<io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition>
                    connectedPosition() {
                  return java.util.Optional.of(
                      new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
                          "mysql-bin.000001", 41L, null));
                }

                @Override
                public java.util.Optional<MySqlBinlogMessage> readMessage() {
                  return java.util.Optional.empty();
                }

                @Override
                public void close() {}
              };
            });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-factory"))) {
      Connection connection = mockEmptyBinaryLogStatusConnection();
      factory.open(
          new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
              "sourceA",
              "jdbc:mysql://127.0.0.1:3307/appdb",
              "dblog",
              "secret",
              "appdb",
              List.of("appdb.customers"),
              java.util.Map.of(
                  "mysql.serverId", "555",
                  "mysql.sourceEventQueueCapacity", "64"),
              false),
          connection,
          List.of(schema),
          new io.github.aandreakis.dblog.adapter.mysql.internal.JdbcMySqlChunkReader(),
          new io.github.aandreakis.dblog.adapter.mysql.internal.JdbcMySqlWatermarkTableHelper(),
          new io.github.aandreakis.dblog.adapter.mysql.internal.JdbcMySqlHeartbeatTableHelper(),
          new MySqlSourceCheckpointStore(stateStore), NoopTap.INSTANCE);

      assertThat(capturedRequest.get()).isNotNull();
      assertThat(capturedRequest.get().hostname()).isEqualTo("127.0.0.1");
      assertThat(capturedRequest.get().port()).isEqualTo(3307);
      assertThat(capturedRequest.get().databaseName()).isEqualTo("appdb");
      assertThat(capturedRequest.get().serverId()).isEqualTo(555L);
      assertThat(capturedRequest.get().sourceEventQueueCapacity()).isEqualTo(64);
      assertThat(new MySqlSourceCheckpointStore(stateStore).loadBootstrapResumePosition("sourceA"))
          .contains(
              new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
                  "mysql-bin.000001", 41L, null));
    }
  }

  @Test
  void refusesToOpenWhenAGlobalSettingLogsEventsTheLogPathCannotDecode() throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    when(schemaInspector.readLogFeatureSettings(org.mockito.ArgumentMatchers.any()))
        .thenReturn(java.util.Map.of("binlog_transaction_compression", "ON"));
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              throw new AssertionError("the binlog stream must not be opened");
            });

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-factory-refusal"))) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  factory.open(
                      new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                          "sourceA",
                          "jdbc:mysql://127.0.0.1:3307/appdb",
                          "dblog",
                          "secret",
                          "appdb",
                          List.of("appdb.customers"),
                          java.util.Map.of(),
                          false),
                      mock(Connection.class),
                      List.of(),
                      new io.github.aandreakis.dblog.adapter.mysql.internal.JdbcMySqlChunkReader(),
                      new io.github.aandreakis.dblog.adapter.mysql.internal
                          .JdbcMySqlWatermarkTableHelper(),
                      new io.github.aandreakis.dblog.adapter.mysql.internal
                          .JdbcMySqlHeartbeatTableHelper(),
                      new MySqlSourceCheckpointStore(stateStore),
                      NoopTap.INSTANCE))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("binlog_transaction_compression must be OFF");
    }
  }

  @Test
  void refusesToOpenWhenTheLoadedStartPositionContainsATaggedGtid() throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              throw new AssertionError("the binlog stream must not be opened");
            });

    for (boolean asCheckpoint : new boolean[] {true, false}) {
      try (H2RuntimeStateStore stateStore =
          new H2RuntimeStateStore(
              tempDir.resolve("mysql-live-runtime-factory-tagged-gtid-" + asCheckpoint))) {
        MySqlSourceCheckpointStore checkpointStore = new MySqlSourceCheckpointStore(stateStore);
        io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition position =
            new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
                "mysql-bin.000001", 120L, "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-10:rev:1-2");
        if (asCheckpoint) {
          checkpointStore.save("sourceA", position);
        } else {
          checkpointStore.saveBootstrapResumePosition("sourceA", position);
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () ->
                    factory.open(
                        new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                            "sourceA",
                            "jdbc:mysql://127.0.0.1:3307/appdb",
                            "dblog",
                            "secret",
                            "appdb",
                            List.of("appdb.customers"),
                            java.util.Map.of(),
                            false),
                        mock(Connection.class),
                        List.of(),
                        new JdbcMySqlChunkReader(),
                        new JdbcMySqlWatermarkTableHelper(),
                        new JdbcMySqlHeartbeatTableHelper(),
                        checkpointStore,
                        NoopTap.INSTANCE))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("stored resume position for source sourceA")
            .hasMessageContaining("tagged GTID")
            .hasMessageContaining("Reset the source's stored state and run a fresh dump");
        assertThat(stateStore.schemas().loadFullDumpRequiredSignals()).isEmpty();
      }
    }
  }

  @Test
  void seedsStartPositionFromCurrentBinaryLogStatusWhenNoCheckpointOrBootstrapResumeExists()
      throws Exception {
    AtomicReference<MySqlBinlogStreamRequest> capturedRequest = new AtomicReference<>();
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              capturedRequest.set(request);
              return new MySqlBinlogStream() {
                @Override
                public java.util.Optional<io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition>
                    connectedPosition() {
                  return java.util.Optional.empty();
                }

                @Override
                public java.util.Optional<MySqlBinlogMessage> readMessage() {
                  return java.util.Optional.empty();
                }

                @Override
                public void close() {}
              };
            });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));

    java.sql.Connection sqlConnection = mock(java.sql.Connection.class);
    java.sql.Statement statement = mock(java.sql.Statement.class);
    java.sql.ResultSet resultSet = mock(java.sql.ResultSet.class);
    when(sqlConnection.createStatement()).thenReturn(statement);
    when(statement.executeQuery("SHOW BINARY LOG STATUS")).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("mysql-bin.000009");
    when(resultSet.getLong(2)).thenReturn(98765L);
    when(resultSet.getString(5)).thenReturn("server-1:1-9");

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-factory-seeded"))) {
      factory.open(
          new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
              "sourceA",
              "jdbc:mysql://127.0.0.1:3307/appdb",
              "dblog",
              "secret",
              "appdb",
              List.of("appdb.customers"),
              java.util.Map.of(),
              false),
          sqlConnection,
          List.of(schema),
          new io.github.aandreakis.dblog.adapter.mysql.internal.JdbcMySqlChunkReader(),
          new io.github.aandreakis.dblog.adapter.mysql.internal.JdbcMySqlWatermarkTableHelper(),
          new io.github.aandreakis.dblog.adapter.mysql.internal.JdbcMySqlHeartbeatTableHelper(),
          new MySqlSourceCheckpointStore(stateStore), NoopTap.INSTANCE);

      assertThat(capturedRequest.get().startPosition())
          .isEqualTo(
              new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
                  "mysql-bin.000009", 98765L, "server-1:1-9"));
    }
  }

  @Test
  void matchesLowercaseBinlogTableMapToMixedCaseSchemaWhenLowerCaseTableNamesIsEnabled()
      throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 1, "FULL"));
    io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition pos1 =
        new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition("mysql-bin.000001", 100L, null);
    io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition pos2 =
        new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition("mysql-bin.000001", 120L, null);
    io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition pos3 =
        new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition("mysql-bin.000001", 140L, null);
    Instant ts = Instant.parse("2026-04-11T00:00:00Z");
    java.util.ArrayDeque<MySqlBinlogMessage> messages =
        new java.util.ArrayDeque<>(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos1, ts),
                new MySqlBinlogMessage.WriteRows(7L, List.<Object[]>of(new Object[] {1L, "one"}), pos2, ts),
                new MySqlBinlogMessage.Commit("xid-1", pos3, ts)));
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request ->
                new MySqlBinlogStream() {
                  @Override
                  public java.util.Optional<MySqlBinlogMessage> readMessage() {
                    return java.util.Optional.ofNullable(messages.pollFirst());
                  }

                  @Override
                  public void close() {}
                });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "AppDB", "Widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            ts);

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-factory-lctn"))) {
      Connection connection = mockEmptyBinaryLogStatusConnection();
      var opened =
          factory.open(
              new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                  "sourceA",
                  "jdbc:mysql://127.0.0.1:3307/AppDB",
                  "dblog",
                  "secret",
                  "AppDB",
                  List.of("AppDB.Widgets"),
                  java.util.Map.of(),
                  false),
              connection,
              List.of(schema),
              new JdbcMySqlChunkReader(),
              new JdbcMySqlWatermarkTableHelper(),
              new JdbcMySqlHeartbeatTableHelper(),
              new MySqlSourceCheckpointStore(stateStore),
              NoopTap.INSTANCE);

      var tx = opened.runtime().readPendingTransaction();
      assertThat(tx).isPresent();
      assertThat(tx.orElseThrow().events()).hasSize(1);
      assertThat(tx.orElseThrow().events().getFirst().tableId())
          .isEqualTo(new io.github.aandreakis.dblog.core.model.TableId("sourceA", "AppDB", "Widgets"));
      opened.runtime().close();
    }
  }

  @Test
  void failsClosedWithFullDumpSignalWhenGtidPurgedHasGapBeyondCheckpointGtidSet()
      throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    java.util.concurrent.atomic.AtomicBoolean streamOpened =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              streamOpened.set(true);
              throw new AssertionError("stream should not open when gtid_purged has a gap");
            });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));

    Connection sqlConnection = mock(Connection.class);
    java.sql.Statement showLogsStatement = mock(java.sql.Statement.class);
    java.sql.ResultSet showLogsResultSet = mock(java.sql.ResultSet.class);
    when(sqlConnection.createStatement()).thenReturn(showLogsStatement);
    when(showLogsStatement.executeQuery("SHOW BINARY LOGS")).thenReturn(showLogsResultSet);
    when(showLogsResultSet.next()).thenReturn(true, false);
    when(showLogsResultSet.getString(1)).thenReturn("mysql-bin.000009");
    java.sql.PreparedStatement gtidStatement = mock(java.sql.PreparedStatement.class);
    java.sql.ResultSet gtidResultSet = mock(java.sql.ResultSet.class);
    when(sqlConnection.prepareStatement(
            "SELECT @@GLOBAL.gtid_purged, GTID_SUBSET(@@GLOBAL.gtid_purged, ?),"
                + " @@GLOBAL.gtid_executed, GTID_SUBSET(?, @@GLOBAL.gtid_executed)"))
        .thenReturn(gtidStatement);
    when(gtidStatement.executeQuery()).thenReturn(gtidResultSet);
    when(gtidResultSet.next()).thenReturn(true);
    when(gtidResultSet.getString(1)).thenReturn("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-100");
    when(gtidResultSet.getObject(2)).thenReturn(0L);
    when(gtidResultSet.getString(3)).thenReturn("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-120");
    when(gtidResultSet.getObject(4)).thenReturn(1L);

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-gtid-purged-gap"))) {
      MySqlSourceCheckpointStore checkpointStore = new MySqlSourceCheckpointStore(stateStore);
      checkpointStore.save(
          "sourceA",
          new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
              "mysql-bin.000001", 120L, "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-50"));

      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  factory.open(
                      new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                          "sourceA",
                          "jdbc:mysql://127.0.0.1:3307/appdb",
                          "dblog",
                          "secret",
                          "appdb",
                          List.of("appdb.customers"),
                          java.util.Map.of(),
                          false),
                      sqlConnection,
                      List.of(schema),
                      new JdbcMySqlChunkReader(),
                      new JdbcMySqlWatermarkTableHelper(),
                      new JdbcMySqlHeartbeatTableHelper(),
                      checkpointStore,
                      NoopTap.INSTANCE))
          .isInstanceOf(
              io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
          .hasMessageContaining("gtid_purged")
          .hasMessageContaining("full dump required");

      assertThat(streamOpened.get()).isFalse();
      assertThat(stateStore.schemas().loadFullDumpRequiredSignals())
          .singleElement()
          .satisfies(
              signal -> {
                assertThat(signal.sourceId()).isEqualTo("sourceA");
                assertThat(signal.tableId()).isNull();
                assertThat(signal.reason()).contains("gtid_purged");
              });
    }
  }

  @Test
  void allowsGtidResumeWhenGtidPurgedIsSubsetOfCheckpointGtidSet() throws Exception {
    AtomicReference<MySqlBinlogStreamRequest> capturedRequest = new AtomicReference<>();
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              capturedRequest.set(request);
              return new MySqlBinlogStream() {
                @Override
                public java.util.Optional<MySqlBinlogMessage> readMessage() {
                  return java.util.Optional.empty();
                }

                @Override
                public void close() {}
              };
            });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));

    Connection sqlConnection = mock(Connection.class);
    java.sql.Statement showLogsStatement = mock(java.sql.Statement.class);
    java.sql.ResultSet showLogsResultSet = mock(java.sql.ResultSet.class);
    when(sqlConnection.createStatement()).thenReturn(showLogsStatement);
    when(showLogsStatement.executeQuery("SHOW BINARY LOGS")).thenReturn(showLogsResultSet);
    when(showLogsResultSet.next()).thenReturn(true, false);
    when(showLogsResultSet.getString(1)).thenReturn("mysql-bin.000009");
    java.sql.PreparedStatement gtidStatement = mock(java.sql.PreparedStatement.class);
    java.sql.ResultSet gtidResultSet = mock(java.sql.ResultSet.class);
    when(sqlConnection.prepareStatement(
            "SELECT @@GLOBAL.gtid_purged, GTID_SUBSET(@@GLOBAL.gtid_purged, ?),"
                + " @@GLOBAL.gtid_executed, GTID_SUBSET(?, @@GLOBAL.gtid_executed)"))
        .thenReturn(gtidStatement);
    when(gtidStatement.executeQuery()).thenReturn(gtidResultSet);
    when(gtidResultSet.next()).thenReturn(true);
    when(gtidResultSet.getString(1)).thenReturn("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-50");
    when(gtidResultSet.getObject(2)).thenReturn(1L);
    when(gtidResultSet.getString(3)).thenReturn("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-150");
    when(gtidResultSet.getObject(4)).thenReturn(1L);

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-gtid-purged-ok"))) {
      MySqlSourceCheckpointStore checkpointStore = new MySqlSourceCheckpointStore(stateStore);
      io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition checkpoint =
          new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
              "mysql-bin.000001", 120L, "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-100");
      checkpointStore.save("sourceA", checkpoint);

      var opened =
          factory.open(
              new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                  "sourceA",
                  "jdbc:mysql://127.0.0.1:3307/appdb",
                  "dblog",
                  "secret",
                  "appdb",
                  List.of("appdb.customers"),
                  java.util.Map.of(),
                  false),
              sqlConnection,
              List.of(schema),
              new JdbcMySqlChunkReader(),
              new JdbcMySqlWatermarkTableHelper(),
              new JdbcMySqlHeartbeatTableHelper(),
              checkpointStore,
              NoopTap.INSTANCE);

      assertThat(capturedRequest.get().useGtidResume()).isTrue();
      assertThat(capturedRequest.get().startPosition()).isEqualTo(checkpoint);
      assertThat(stateStore.schemas().loadFullDumpRequiredSignals()).isEmpty();
      opened.runtime().close();
    }
  }

  @Test
  void closesOpenedBinlogStreamWhenPostOpenInitializationFails() throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 1, "FULL"));
    java.util.concurrent.atomic.AtomicBoolean streamClosed =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request ->
                new MySqlBinlogStream() {
                  @Override
                  public java.util.Optional<MySqlBinlogMessage> readMessage() {
                    return java.util.Optional.empty();
                  }

                  @Override
                  public void close() {
                    streamClosed.set(true);
                  }
                });
    // Two schemas colliding case-insensitively under lower_case_table_names=1 force
    // new MySqlBinlogSession(...) to fail AFTER streamFactory.open(...) succeeded.
    TableSchema first =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "Widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));
    TableSchema second =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-stream-leak"))) {
      Connection connection = mockEmptyBinaryLogStatusConnection();
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  factory.open(
                      new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                          "sourceA",
                          "jdbc:mysql://127.0.0.1:3307/appdb",
                          "dblog",
                          "secret",
                          "appdb",
                          List.of("appdb.Widgets", "appdb.widgets"),
                          java.util.Map.of(),
                          false),
                      connection,
                      List.of(first, second),
                      new JdbcMySqlChunkReader(),
                      new JdbcMySqlWatermarkTableHelper(),
                      new JdbcMySqlHeartbeatTableHelper(),
                      new MySqlSourceCheckpointStore(stateStore),
                      NoopTap.INSTANCE))
          .isInstanceOf(IllegalArgumentException.class);

      assertThat(streamClosed.get()).isTrue();
    }
  }

  @Test
  void persistsFullDumpRequiredSignalWhenBinlogStreamOpenFailsWithFatalError1236() throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              throw io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException
                  .sourceLevel("MySQL binlog server reported fatal binlog error 1236; full dump required");
            });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-1236-open"))) {
      Connection connection = mockEmptyBinaryLogStatusConnection();
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  factory.open(
                      new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                          "sourceA",
                          "jdbc:mysql://127.0.0.1:3307/appdb",
                          "dblog",
                          "secret",
                          "appdb",
                          List.of("appdb.customers"),
                          java.util.Map.of(),
                          false),
                      connection,
                      List.of(schema),
                      new JdbcMySqlChunkReader(),
                      new JdbcMySqlWatermarkTableHelper(),
                      new JdbcMySqlHeartbeatTableHelper(),
                      new MySqlSourceCheckpointStore(stateStore),
                      NoopTap.INSTANCE))
          .isInstanceOf(
              io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
          .hasMessageContaining("1236");

      assertThat(stateStore.schemas().loadFullDumpRequiredSignals())
          .singleElement()
          .satisfies(signal -> assertThat(signal.reason()).contains("1236"));
    }
  }

  @Test
  void fallsBackToShowMasterStatusOnlyOnSyntaxErrorsAndPropagatesPermissionOrConnectionFailures()
      throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));
    io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig config =
        new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
            "sourceA",
            "jdbc:mysql://127.0.0.1:3307/appdb",
            "dblog",
            "secret",
            "appdb",
            List.of("appdb.customers"),
            java.util.Map.of(),
            false);

    // Case 1: MySQL 8.0 syntax error (1064) on SHOW BINARY LOG STATUS falls back to SHOW MASTER STATUS.
    AtomicReference<MySqlBinlogStreamRequest> capturedRequest = new AtomicReference<>();
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              capturedRequest.set(request);
              return new MySqlBinlogStream() {
                @Override
                public java.util.Optional<MySqlBinlogMessage> readMessage() {
                  return java.util.Optional.empty();
                }

                @Override
                public void close() {}
              };
            });
    Connection mysql80Conn = mock(Connection.class);
    java.sql.Statement mysql80Stmt = mock(java.sql.Statement.class);
    java.sql.ResultSet mysql80Rs = mock(java.sql.ResultSet.class);
    when(mysql80Conn.createStatement()).thenReturn(mysql80Stmt);
    when(mysql80Stmt.executeQuery("SHOW BINARY LOG STATUS"))
        .thenThrow(
            new java.sql.SQLException(
                "You have an error in your SQL syntax near 'BINARY LOG STATUS'", "42000", 1064));
    when(mysql80Stmt.executeQuery("SHOW MASTER STATUS")).thenReturn(mysql80Rs);
    when(mysql80Rs.next()).thenReturn(true);
    when(mysql80Rs.getString(1)).thenReturn("mysql-bin.000008");
    when(mysql80Rs.getLong(2)).thenReturn(1234L);
    when(mysql80Rs.getString(5)).thenReturn("server-1:1-8");

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-status-fallback-ok"))) {
      var opened =
          factory.open(
              config,
              mysql80Conn,
              List.of(schema),
              new JdbcMySqlChunkReader(),
              new JdbcMySqlWatermarkTableHelper(),
              new JdbcMySqlHeartbeatTableHelper(),
              new MySqlSourceCheckpointStore(stateStore),
              NoopTap.INSTANCE);
      assertThat(capturedRequest.get().startPosition())
          .isEqualTo(
              new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
                  "mysql-bin.000008", 1234L, "server-1:1-8"));
      assertThat(capturedRequest.get().useGtidResume()).isTrue();
      opened.runtime().close();
    }

    // Case 2: Permission error (1227, SQLState 42000) MUST NOT fall back or return null.
    java.util.concurrent.atomic.AtomicBoolean streamOpenedOnPermError =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    MySqlLiveRuntimeFactory failFactory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              streamOpenedOnPermError.set(true);
              throw new AssertionError("stream must not open when binary log status fails");
            });
    Connection permConn = mock(Connection.class);
    java.sql.Statement permStmt = mock(java.sql.Statement.class);
    when(permConn.createStatement()).thenReturn(permStmt);
    when(permStmt.executeQuery("SHOW BINARY LOG STATUS"))
        .thenThrow(
            new java.sql.SQLException(
                "Access denied; you need REPLICATION CLIENT privilege", "42000", 1227));

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-status-perm-error"))) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  failFactory.open(
                      config,
                      permConn,
                      List.of(schema),
                      new JdbcMySqlChunkReader(),
                      new JdbcMySqlWatermarkTableHelper(),
                      new JdbcMySqlHeartbeatTableHelper(),
                      new MySqlSourceCheckpointStore(stateStore),
                      NoopTap.INSTANCE))
          .isInstanceOf(java.sql.SQLException.class)
          .hasMessageContaining("REPLICATION CLIENT");
      assertThat(streamOpenedOnPermError.get()).isFalse();
      org.mockito.Mockito.verify(permStmt, org.mockito.Mockito.never())
          .executeQuery("SHOW MASTER STATUS");
    }

    // Case 3: Connection drop (08S01) MUST propagate instead of silently dropping gtidSet.
    Connection connDrop = mock(Connection.class);
    java.sql.Statement dropStmt = mock(java.sql.Statement.class);
    when(connDrop.createStatement()).thenReturn(dropStmt);
    when(dropStmt.executeQuery("SHOW BINARY LOG STATUS"))
        .thenThrow(new java.sql.SQLException("Communications link failure", "08S01", 0));

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-status-conn-drop"))) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  failFactory.open(
                      config,
                      connDrop,
                      List.of(schema),
                      new JdbcMySqlChunkReader(),
                      new JdbcMySqlWatermarkTableHelper(),
                      new JdbcMySqlHeartbeatTableHelper(),
                      new MySqlSourceCheckpointStore(stateStore),
                      NoopTap.INSTANCE))
          .isInstanceOf(java.sql.SQLException.class)
          .hasMessageContaining("Communications link failure");
      org.mockito.Mockito.verify(dropStmt, org.mockito.Mockito.never())
          .executeQuery("SHOW MASTER STATUS");
    }

    // Case 4: Fallback SHOW MASTER STATUS failure must also propagate instead of returning null.
    Connection fallbackFailConn = mock(Connection.class);
    java.sql.Statement fallbackFailStmt = mock(java.sql.Statement.class);
    when(fallbackFailConn.createStatement()).thenReturn(fallbackFailStmt);
    when(fallbackFailStmt.executeQuery("SHOW BINARY LOG STATUS"))
        .thenThrow(new java.sql.SQLException("You have an error in your SQL syntax", "42000", 1064));
    when(fallbackFailStmt.executeQuery("SHOW MASTER STATUS"))
        .thenThrow(
            new java.sql.SQLException(
                "Access denied; you need REPLICATION CLIENT privilege", "42000", 1227));

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-status-fallback-fail"))) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  failFactory.open(
                      config,
                      fallbackFailConn,
                      List.of(schema),
                      new JdbcMySqlChunkReader(),
                      new JdbcMySqlWatermarkTableHelper(),
                      new JdbcMySqlHeartbeatTableHelper(),
                      new MySqlSourceCheckpointStore(stateStore),
                      NoopTap.INSTANCE))
          .isInstanceOf(java.sql.SQLException.class)
          .hasMessageContaining("REPLICATION CLIENT");
    }
  }

  @Test
  void pinsSessionTimeZoneToUtcForMysqlConnectionsAndSkipsNonMysqlConnections() throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));

    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request ->
                new MySqlBinlogStream() {
                  @Override
                  public java.util.Optional<MySqlBinlogMessage> readMessage() {
                    return java.util.Optional.empty();
                  }

                  @Override
                  public void close() {}
                });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));
    io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig config =
        new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
            "sourceA",
            "jdbc:mysql://127.0.0.1:3306/appdb",
            "dblog",
            "secret",
            "appdb",
            List.of("appdb.customers"),
            java.util.Map.of(),
            false);

    // Real MySQL connection (identified via JDBC metadata URL/product name) must pin session TZ.
    Connection mysqlConn = mock(Connection.class);
    java.sql.DatabaseMetaData mysqlMeta = mock(java.sql.DatabaseMetaData.class);
    java.sql.Statement mysqlStmt = mock(java.sql.Statement.class);
    java.sql.ResultSet statusRs = mock(java.sql.ResultSet.class);
    when(mysqlConn.getMetaData()).thenReturn(mysqlMeta);
    when(mysqlMeta.getURL()).thenReturn("jdbc:mysql://127.0.0.1:3306/appdb");
    when(mysqlMeta.getDatabaseProductName()).thenReturn("MySQL");
    when(mysqlConn.createStatement()).thenReturn(mysqlStmt);
    when(mysqlStmt.executeQuery("SHOW BINARY LOG STATUS")).thenReturn(statusRs);
    when(statusRs.next()).thenReturn(false);

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-tz-pin-real"))) {
      var opened =
          factory.open(
              config,
              mysqlConn,
              List.of(schema),
              new JdbcMySqlChunkReader(),
              new JdbcMySqlWatermarkTableHelper(),
              new JdbcMySqlHeartbeatTableHelper(),
              new MySqlSourceCheckpointStore(stateStore),
              NoopTap.INSTANCE);
      org.mockito.Mockito.verify(mysqlStmt).execute("SET SESSION time_zone = '+00:00'");
      opened.runtime().close();
    }

    // Non-MySQL H2 mock connection must skip MySQL-specific SET SESSION time_zone gracefully.
    Connection h2Conn = mock(Connection.class);
    java.sql.DatabaseMetaData h2Meta = mock(java.sql.DatabaseMetaData.class);
    java.sql.Statement h2Stmt = mock(java.sql.Statement.class);
    java.sql.ResultSet h2StatusRs = mock(java.sql.ResultSet.class);
    when(h2Conn.getMetaData()).thenReturn(h2Meta);
    when(h2Meta.getURL()).thenReturn("jdbc:h2:mem:unit_test");
    when(h2Meta.getDatabaseProductName()).thenReturn("H2");
    when(h2Conn.createStatement()).thenReturn(h2Stmt);
    when(h2Stmt.executeQuery("SHOW BINARY LOG STATUS")).thenReturn(h2StatusRs);
    when(h2StatusRs.next()).thenReturn(false);

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-tz-pin-h2"))) {
      var opened =
          factory.open(
              config,
              h2Conn,
              List.of(schema),
              new JdbcMySqlChunkReader(),
              new JdbcMySqlWatermarkTableHelper(),
              new JdbcMySqlHeartbeatTableHelper(),
              new MySqlSourceCheckpointStore(stateStore),
              NoopTap.INSTANCE);
      org.mockito.Mockito.verify(h2Stmt, org.mockito.Mockito.never())
          .execute("SET SESSION time_zone = '+00:00'");
      opened.runtime().close();
    }
  }

  @Test
  void failsClosedWithFullDumpSignalWhenCheckpointGtidSetIsNotSubsetOfServerGtidExecuted()
      throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    java.util.concurrent.atomic.AtomicBoolean streamOpened =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request -> {
              streamOpened.set(true);
              throw new AssertionError("stream must not open when server is missing checkpoint GTIDs");
            });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));

    Connection sqlConnection = mock(Connection.class);
    java.sql.PreparedStatement gtidStatement = mock(java.sql.PreparedStatement.class);
    java.sql.ResultSet gtidResultSet = mock(java.sql.ResultSet.class);
    when(sqlConnection.prepareStatement(
            "SELECT @@GLOBAL.gtid_purged, GTID_SUBSET(@@GLOBAL.gtid_purged, ?),"
                + " @@GLOBAL.gtid_executed, GTID_SUBSET(?, @@GLOBAL.gtid_executed)"))
        .thenReturn(gtidStatement);
    when(gtidStatement.executeQuery()).thenReturn(gtidResultSet);
    when(gtidResultSet.next()).thenReturn(true);
    when(gtidResultSet.getString(1)).thenReturn("");
    when(gtidResultSet.getObject(2)).thenReturn(1L);
    when(gtidResultSet.getString(3)).thenReturn("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-99");
    when(gtidResultSet.getObject(4)).thenReturn(0L);

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-live-runtime-gtid-executed-gap"))) {
      MySqlSourceCheckpointStore checkpointStore = new MySqlSourceCheckpointStore(stateStore);
      checkpointStore.save(
          "sourceA",
          new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
              "mysql-bin.000001", 120L, "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-100"));

      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  factory.open(
                      new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                          "sourceA",
                          "jdbc:mysql://127.0.0.1:3307/appdb",
                          "dblog",
                          "secret",
                          "appdb",
                          List.of("appdb.customers"),
                          java.util.Map.of(),
                          false),
                      sqlConnection,
                      List.of(schema),
                      new JdbcMySqlChunkReader(),
                      new JdbcMySqlWatermarkTableHelper(),
                      new JdbcMySqlHeartbeatTableHelper(),
                      checkpointStore,
                      NoopTap.INSTANCE))
          .isInstanceOf(
              io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
          .hasMessageContaining("gtid_executed")
          .hasMessageContaining("full dump required");

      assertThat(streamOpened.get()).isFalse();
      assertThat(stateStore.schemas().loadFullDumpRequiredSignals())
          .singleElement()
          .satisfies(signal -> assertThat(signal.reason()).contains("gtid_executed"));
    }
  }

  @Test
  void persistsInitialConnectedPositionRatherThanLiveAdvancedConnectedPositionOnBootstrap()
      throws Exception {
    JdbcMySqlSourceSchemaInspector schemaInspector = mock(JdbcMySqlSourceSchemaInspector.class);
    when(schemaInspector.readServerCapabilities(org.mockito.ArgumentMatchers.any()))
        .thenReturn(new MySqlServerCapabilities(true, "ROW", "FULL", true, 0, "FULL"));
    io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition initialPos =
        new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
            "mysql-bin.000001", 100L, "server-1:1-5");
    io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition advancedLivePos =
        new io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition(
            "mysql-bin.000001", 900L, "server-1:1-9");
    MySqlLiveRuntimeFactory factory =
        new MySqlLiveRuntimeFactory(
            schemaInspector,
            request ->
                new MySqlBinlogStream() {
                  @Override
                  public java.util.Optional<io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition>
                      initialConnectedPosition() {
                    return java.util.Optional.of(initialPos);
                  }

                  @Override
                  public java.util.Optional<io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition>
                      connectedPosition() {
                    return java.util.Optional.of(advancedLivePos);
                  }

                  @Override
                  public java.util.Optional<MySqlBinlogMessage> readMessage() {
                    return java.util.Optional.empty();
                  }

                  @Override
                  public void close() {}
                });
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("sourceA", "appdb", "customers"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("mysql-bootstrap-initial-pos"))) {
      Connection connection = mockEmptyBinaryLogStatusConnection();
      var opened =
          factory.open(
              new io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig(
                  "sourceA",
                  "jdbc:mysql://127.0.0.1:3307/appdb",
                  "dblog",
                  "secret",
                  "appdb",
                  List.of("appdb.customers"),
                  java.util.Map.of(),
                  false),
              connection,
              List.of(schema),
              new JdbcMySqlChunkReader(),
              new JdbcMySqlWatermarkTableHelper(),
              new JdbcMySqlHeartbeatTableHelper(),
              new MySqlSourceCheckpointStore(stateStore),
              NoopTap.INSTANCE);

      assertThat(new MySqlSourceCheckpointStore(stateStore).loadBootstrapResumePosition("sourceA"))
          .contains(initialPos);
      opened.runtime().close();
    }
  }

  private static Connection mockEmptyBinaryLogStatusConnection() throws Exception {
    Connection sqlConnection = mock(Connection.class);
    java.sql.Statement statement = mock(java.sql.Statement.class);
    java.sql.ResultSet resultSet = mock(java.sql.ResultSet.class);
    when(sqlConnection.createStatement()).thenReturn(statement);
    when(statement.executeQuery("SHOW BINARY LOG STATUS")).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);
    return sqlConnection;
  }
}
