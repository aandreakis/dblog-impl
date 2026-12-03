package io.github.aandreakis.dblog.adapter.mysql.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.GtidSet;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.MySqlGtid;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.XAPrepareEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializationException;
import com.github.shyiko.mysql.binlog.event.deserialization.MissingTableMapEventException;
import com.github.shyiko.mysql.binlog.network.IdentityVerificationException;
import com.github.shyiko.mysql.binlog.network.ServerException;
import io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException;
import io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition;
import io.github.aandreakis.dblog.runtime.host.RuntimeFailureClassifier;
import io.github.aandreakis.dblog.runtime.host.RuntimeFailureDisposition;
import io.github.aandreakis.dblog.runtime.sql.BoundedSourceEventQueue;
import java.io.EOFException;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.time.Duration;
import java.time.Instant;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class JdbcMySqlBinlogStreamFactoryTranslationTests {
  private static final Instant TX_TIME = Instant.parse("2026-03-21T00:00:00Z");

  @Test
  void translatesTableMapUsingClientFilenameFallbackAndCopiesMetadata() throws Exception {
    TableMapEventData tableMap = mock(TableMapEventData.class);
    TableMapEventMetadata metadata = mock(TableMapEventMetadata.class);
    byte[] columnTypes = new byte[] {3, 15};
    int[] columnMetadata = new int[] {0, 20};
    BitSet nullability = new BitSet();
    nullability.set(1);
    BitSet signedness = new BitSet();
    signedness.set(0);
    String[] enumValues = new String[] {"NEW", "DONE"};
    String[] setValues = new String[] {"READ", "WRITE"};
    LinkedHashMap<Integer, Integer> prefixedPrimaryKeys = new LinkedHashMap<>();
    prefixedPrimaryKeys.put(1, 16);

    when(tableMap.getTableId()).thenReturn(7L);
    when(tableMap.getDatabase()).thenReturn("appdb");
    when(tableMap.getTable()).thenReturn("widgets");
    when(tableMap.getColumnTypes()).thenReturn(columnTypes);
    when(tableMap.getColumnMetadata()).thenReturn(columnMetadata);
    when(tableMap.getColumnNullability()).thenReturn(nullability);
    when(tableMap.getEventMetadata()).thenReturn(metadata);
    when(metadata.getColumnNames()).thenReturn(List.of("id", "status"));
    when(metadata.getSimplePrimaryKeys()).thenReturn(List.of(0));
    when(metadata.getPrimaryKeysWithPrefix()).thenReturn(prefixedPrimaryKeys);
    when(metadata.getSignedness()).thenReturn(signedness);
    when(metadata.getEnumStrValues()).thenReturn(List.<String[]>of(enumValues));
    when(metadata.getSetStrValues()).thenReturn(List.<String[]>of(setValues));

    BinaryLogClient client = mock(BinaryLogClient.class);
    when(client.getBinlogFilename()).thenReturn("mysql-bin.000321");
    AtomicReference<String> currentFilename = new AtomicReference<>("");
    AtomicReference<GtidSet> currentGtidSet =
        new AtomicReference<>(new GtidSet("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-9"));
    AtomicReference<MySqlSourcePosition> currentPosition = new AtomicReference<>();

    MySqlBinlogMessage.TableMap translated =
        (MySqlBinlogMessage.TableMap)
            translate(
                tableMap,
                header(456L, TX_TIME),
                client,
                currentFilename,
                currentGtidSet,
                currentPosition);

    columnTypes[0] = 99;
    columnMetadata[1] = 999;
    nullability.clear(1);
    signedness.clear(0);
    enumValues[0] = "BROKEN";
    setValues[0] = "BROKEN";

    assertThat(currentFilename.get()).isEqualTo("mysql-bin.000321");
    assertThat(translated.tableId()).isEqualTo(7L);
    assertThat(translated.databaseName()).isEqualTo("appdb");
    assertThat(translated.tableName()).isEqualTo("widgets");
    assertThat(translated.position())
        .isEqualTo(
            new MySqlSourcePosition(
                "mysql-bin.000321",
                456L,
                "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-9"));
    assertThat(translated.eventTimestamp()).isEqualTo(TX_TIME);
    assertThat(currentPosition.get()).isEqualTo(translated.position());
    assertThat(translated.columnTypes()).containsExactly((byte) 3, (byte) 15);
    assertThat(translated.columnMetadata()).containsExactly(0, 20);
    assertThat(translated.columnNullability()).isEqualTo(bitSetOf(1));
    assertThat(translated.columnNames()).containsExactly("id", "status");
    assertThat(translated.primaryKeyColumnIndexes()).containsExactly(0, 1);
    assertThat(translated.signedness()).isEqualTo(bitSetOf(0));
    assertThat(translated.enumValues()).hasSize(1);
    assertThat(translated.enumValues().get(0)).containsExactly("NEW", "DONE");
    assertThat(translated.setValues()).hasSize(1);
    assertThat(translated.setValues().get(0)).containsExactly("READ", "WRITE");
  }

  @Test
  void failsClosedWhenFilenameIsUnknownBeforeANonRotateEvent() throws Exception {
    QueryEventData query = mock(QueryEventData.class);
    when(query.getDatabase()).thenReturn("appdb");
    when(query.getSql()).thenReturn("BEGIN");

    BinaryLogClient client = mock(BinaryLogClient.class);
    when(client.getBinlogFilename()).thenReturn(null);

    assertThatThrownBy(
            () ->
                translate(
                    query,
                    header(456L, TX_TIME),
                    client,
                    new AtomicReference<>(null),
                    new AtomicReference<>(null),
                    new AtomicReference<>(null)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("before the current binlog filename was known");
  }

  @Test
  void accumulatesMySqlGtidSetAcrossEvents() throws Exception {
    BinaryLogClient client = mock(BinaryLogClient.class);
    when(client.getBinlogFilename()).thenReturn("mysql-bin.000001");
    AtomicReference<String> currentFilename = new AtomicReference<>("mysql-bin.000001");
    AtomicReference<GtidSet> currentGtidSet = new AtomicReference<>();
    AtomicReference<MySqlSourcePosition> currentPosition = new AtomicReference<>();

    GtidEventData gtidEvent = mock(GtidEventData.class);
    when(gtidEvent.getMySqlGtid())
        .thenReturn(MySqlGtid.fromString("24BC785E-9D1B-11EE-B9D1-0242AC120002:1"));

    QueryEventData query = mock(QueryEventData.class);
    when(query.getDatabase()).thenReturn("appdb");
    when(query.getSql()).thenReturn("BEGIN");

    MySqlBinlogMessage.Gtid gtidMessage =
        (MySqlBinlogMessage.Gtid)
            translate(
                gtidEvent,
                header(222L, TX_TIME),
                client,
                currentFilename,
                currentGtidSet,
                currentPosition);
    MySqlBinlogMessage.Query queryMessage =
        (MySqlBinlogMessage.Query)
            translate(
                query,
                header(333L, TX_TIME.plusSeconds(1)),
                client,
                currentFilename,
                currentGtidSet,
                currentPosition);

    assertThat(gtidMessage.gtid())
        .isEqualTo("24bc785e-9d1b-11ee-b9d1-0242ac120002:1");
    assertThat(currentGtidSet.get()).isNotNull();
    assertThat(currentGtidSet.get().toString())
        .isEqualTo("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-1");
    assertThat(queryMessage.position())
        .isEqualTo(
            new MySqlSourcePosition(
                "mysql-bin.000001",
                333L,
                "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-1"));
    assertThat(currentPosition.get()).isEqualTo(queryMessage.position());
  }

  @Test
  void configuresGtidResumeOnlyWhenExplicitlyRequested() {
    BinaryLogClient client = mock(BinaryLogClient.class);
    MySqlSourcePosition startPosition =
        new MySqlSourcePosition("mysql-bin.000123", 456789L, "uuid:1-42");

    JdbcMySqlBinlogStreamFactory.configureStartPosition(
        client,
        new MySqlBinlogStreamRequest(
            "127.0.0.1",
            3306,
            "appdb",
            "dblog",
            "dblog",
            223344L,
            startPosition,
            false,
            Duration.ofSeconds(5),
            Duration.ofSeconds(5),
            Duration.ofSeconds(300),
            Duration.ofMinutes(10),
            50_000));

    verify(client).setBinlogFilename("mysql-bin.000123");
    verify(client).setBinlogPosition(456789L);
    verify(client).setGtidSet("uuid:1-42");
    verify(client).setUseBinlogFilenamePositionInGtidMode(true);

    BinaryLogClient fallbackClient = mock(BinaryLogClient.class);
    JdbcMySqlBinlogStreamFactory.configureStartPosition(
        fallbackClient,
        new MySqlBinlogStreamRequest(
            "127.0.0.1",
            3306,
            "appdb",
            "dblog",
            "dblog",
            223344L,
            startPosition,
            true,
            Duration.ofSeconds(5),
            Duration.ofSeconds(5),
            Duration.ofSeconds(300),
            Duration.ofMinutes(10),
            50_000));

    verify(fallbackClient).setBinlogFilename("mysql-bin.000123");
    verify(fallbackClient).setBinlogPosition(456789L);
    verify(fallbackClient).setGtidSet("uuid:1-42");
    verify(fallbackClient).setUseBinlogFilenamePositionInGtidMode(false);
  }

  @Test
  void classifiesFatalServerException1236AsSourceRequiresFullDumpAndNonRetryable() {
    ServerException purgedError =
        new ServerException(
            "Cannot replicate because the master purged required binary logs", 1236, "HY000");

    Exception classified =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            purgedError, "MySQL binlog stream communication failure");

    assertThat(classified)
        .isInstanceOf(SourceRequiresFullDumpException.class)
        .hasMessageContaining("1236")
        .hasMessageContaining("full dump required");
    assertThat(RuntimeFailureClassifier.classifySource(classified))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesServerExceptionsBySqlStateWhileKeepingTransientIoFailuresRetryable() {
    Exception authError =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new ServerException("Access denied for user", 1045, "28000"),
            "MySQL binlog stream communication failure");
    assertThat(authError).isInstanceOf(SQLException.class);
    assertThat(((SQLException) authError).getSQLState()).isEqualTo("28000");
    assertThat(((SQLException) authError).getErrorCode()).isEqualTo(1045);
    assertThat(RuntimeFailureClassifier.classifySource(authError))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);

    Exception privError =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new ServerException("Access denied; you need REPLICATION SLAVE privilege", 1227, "42000"),
            "MySQL binlog stream communication failure");
    assertThat(RuntimeFailureClassifier.classifySource(privError))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);

    Exception unknownServerError =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new ServerException("Fatal master error", 1593, "HY000"),
            "MySQL binlog stream communication failure");
    assertThat(unknownServerError.getMessage()).doesNotContain("communication failure");
    assertThat(RuntimeFailureClassifier.classifySource(unknownServerError))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);

    Exception shutdownError =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new ServerException("Server shutdown in progress", 1053, "08S01"),
            "MySQL binlog stream communication failure");
    assertThat(((SQLException) shutdownError).getSQLState()).isEqualTo("08S01");
    assertThat(RuntimeFailureClassifier.classifySource(shutdownError))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);

    Exception ioError =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new EOFException("Unexpected end of stream"),
            "MySQL binlog stream communication failure");
    assertThat(ioError).isInstanceOf(SQLTransientConnectionException.class);
    assertThat(RuntimeFailureClassifier.classifySource(ioError))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);

    Exception connectTimeoutError =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new TimeoutException("BinaryLogClient was unable to connect in 5000ms"),
            "Failed to open MySQL binlog stream");
    assertThat(connectTimeoutError).isInstanceOf(SQLTransientConnectionException.class);
    assertThat(RuntimeFailureClassifier.classifySource(connectTimeoutError))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);

    Exception connectEofError =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new IOException("Failed to connect to MySQL", new EOFException("EOF during handshake")),
            "Failed to open MySQL binlog stream");
    assertThat(connectEofError).isInstanceOf(SQLTransientConnectionException.class);
    assertThat(RuntimeFailureClassifier.classifySource(connectEofError))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
  }

  @Test
  void upgradesGenericDisconnectFailureWhenServerExceptionArrivesInCommunicationCallback() {
    AtomicReference<Exception> failureRef = new AtomicReference<>();
    io.github.aandreakis.dblog.runtime.sql.BoundedSourceEventQueue<MySqlBinlogMessage> queue =
        new io.github.aandreakis.dblog.runtime.sql.BoundedSourceEventQueue<>("mysql", 8);

    // Simulate onDisconnect winning the race before onCommunicationFailure delivers ServerException 1236.
    SQLTransientConnectionException disconnectFailure =
        new SQLTransientConnectionException("MySQL binlog stream disconnected unexpectedly");
    JdbcMySqlBinlogStreamFactory.recordStreamFailure(failureRef, queue, disconnectFailure, false);
    assertThat(failureRef.get()).isSameAs(disconnectFailure);

    Exception server1236 =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new ServerException("Cannot replicate because the master purged required binary logs", 1236, "HY000"),
            "MySQL binlog stream communication failure");
    JdbcMySqlBinlogStreamFactory.recordStreamFailure(failureRef, queue, server1236, true);
    assertThat(failureRef.get()).isInstanceOf(SourceRequiresFullDumpException.class);
  }

  @Test
  void translatesXaPrepareEventDataIntoXaPrepareMessage() throws Exception {
    XAPrepareEventData xaPrepare = new XAPrepareEventData();
    xaPrepare.setOnePhase(false);
    xaPrepare.setFormatID(7);
    xaPrepare.setGtridLength(4);
    xaPrepare.setBqualLength(2);
    xaPrepare.setData("xid1b1".getBytes(java.nio.charset.StandardCharsets.UTF_8));

    BinaryLogClient client = mock(BinaryLogClient.class);
    AtomicReference<String> currentFilename = new AtomicReference<>("mysql-bin.000001");
    AtomicReference<GtidSet> currentGtidSet = new AtomicReference<>();
    AtomicReference<MySqlSourcePosition> currentPosition = new AtomicReference<>();

    MySqlBinlogMessage.XaPrepare translated =
        (MySqlBinlogMessage.XaPrepare)
            translate(
                xaPrepare,
                header(555L, TX_TIME),
                client,
                currentFilename,
                currentGtidSet,
                currentPosition);

    assertThat(translated.onePhase()).isFalse();
    assertThat(translated.formatId()).isEqualTo(7);
    assertThat(translated.gtrid()).containsExactly("xid1".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    assertThat(translated.bqual()).containsExactly("b1".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    assertThat(translated.position()).isEqualTo(new MySqlSourcePosition("mysql-bin.000001", 555L, null));
  }

  @Test
  void disablesClientKeepAliveAutoReconnectAndConfiguresSocketKeepAliveAndReadTimeout()
      throws Exception {
    BinaryLogClient client = mock(BinaryLogClient.class);
    MySqlBinlogStreamRequest request =
        new MySqlBinlogStreamRequest(
            "127.0.0.1",
            3306,
            "appdb",
            "dblog",
            "dblog",
            223344L,
            null,
            false,
            Duration.ofSeconds(5),
            Duration.ofSeconds(5),
            Duration.ofSeconds(300),
            Duration.ofMinutes(10),
            50_000);

    JdbcMySqlBinlogStreamFactory.configureClientConnectionOptions(client, request);

    verify(client).setServerId(223344L);
    verify(client).setKeepAlive(false);
    verify(client, org.mockito.Mockito.never()).setKeepAlive(true);
    verify(client).setHeartbeatInterval(5_000L);
    verify(client).setNetWriteTimeout(600L);

    org.mockito.ArgumentCaptor<com.github.shyiko.mysql.binlog.network.SocketFactory> factoryCaptor =
        org.mockito.ArgumentCaptor.forClass(
            com.github.shyiko.mysql.binlog.network.SocketFactory.class);
    verify(client).setSocketFactory(factoryCaptor.capture());
    try (java.net.Socket socket = factoryCaptor.getValue().createSocket()) {
      assertThat(socket.getKeepAlive()).isTrue();
      assertThat(socket.getSoTimeout()).isEqualTo(300_000);
    }

    // Without server heartbeats, do not impose a socket read timeout on idle streams.
    BinaryLogClient idleClient = mock(BinaryLogClient.class);
    MySqlBinlogStreamRequest noHeartbeatRequest =
        new MySqlBinlogStreamRequest(
            "127.0.0.1",
            3306,
            "appdb",
            "dblog",
            "dblog",
            223344L,
            null,
            false,
            Duration.ofSeconds(5),
            null,
            Duration.ofSeconds(300),
            Duration.ofMinutes(10),
            50_000);
    JdbcMySqlBinlogStreamFactory.configureClientConnectionOptions(idleClient, noHeartbeatRequest);
    org.mockito.ArgumentCaptor<com.github.shyiko.mysql.binlog.network.SocketFactory>
        idleFactoryCaptor =
            org.mockito.ArgumentCaptor.forClass(
                com.github.shyiko.mysql.binlog.network.SocketFactory.class);
    verify(idleClient).setSocketFactory(idleFactoryCaptor.capture());
    try (java.net.Socket socket = idleFactoryCaptor.getValue().createSocket()) {
      assertThat(socket.getKeepAlive()).isTrue();
      assertThat(socket.getSoTimeout()).isZero();
    }
  }

  @Test
  void classifiesTransportTimeoutsAsRetryableWhileFailingHardOnDeserializationAndIdentityErrors() {
    EventHeaderV4 eventHeader = header(420L, TX_TIME);

    List<Exception> retryableFailures =
        List.of(
            new SocketTimeoutException("Read timed out"),
            new EventDataDeserializationException(
                eventHeader, new SocketTimeoutException("Read timed out mid-packet")),
            new EventDataDeserializationException(
                eventHeader, new EOFException("Unexpected EOF mid-packet")));
    for (Exception input : retryableFailures) {
      Exception classified =
          JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
              input, "MySQL binlog stream event deserialization failure");
      assertThat(classified)
          .as("Expected transient connection exception for %s", input)
          .isInstanceOf(SQLTransientConnectionException.class);
      assertThat(RuntimeFailureClassifier.classifySource(classified))
          .as("Expected RETRYABLE_AVAILABILITY for %s", input)
          .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
    }

    List<Exception> failHardFailures =
        List.of(
            new EventDataDeserializationException(
                eventHeader, new ArrayIndexOutOfBoundsException(99)),
            new EventDataDeserializationException(
                eventHeader, new NullPointerException("corrupt metadata")),
            new EventDataDeserializationException(
                eventHeader, new RuntimeException("corrupt binlog row")),
            new EventDataDeserializationException(
                eventHeader, new MissingTableMapEventException("missing table map")),
            new MissingTableMapEventException("missing table map"),
            new IdentityVerificationException("TLS hostname mismatch"));
    for (Exception input : failHardFailures) {
      Exception classified =
          JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
              input, "MySQL binlog stream event deserialization failure");
      assertThat(classified)
          .as("Expected non-transient SQLException for %s", input)
          .isInstanceOf(SQLException.class)
          .isNotInstanceOf(SQLTransientConnectionException.class);
      assertThat(RuntimeFailureClassifier.classifySource(classified))
          .as("Expected FAIL_HARD_CONTRACT_BREACH for %s", input)
          .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
    }
  }

  @Test
  void eventDeserializationFailureRecordsClassifiedErrorAndDisconnectsClient() throws Exception {
    BinaryLogClient client = mock(BinaryLogClient.class);
    AtomicBoolean closedByCaller = new AtomicBoolean(false);
    AtomicReference<Exception> failure = new AtomicReference<>();
    BoundedSourceEventQueue<MySqlBinlogMessage> queue = new BoundedSourceEventQueue<>("mysql", 8);

    EventDataDeserializationException corruptEvent =
        new EventDataDeserializationException(
            header(421L, TX_TIME), new ArrayIndexOutOfBoundsException(7));

    JdbcMySqlBinlogStreamFactory.handleEventDeserializationFailure(
        client, closedByCaller, failure, queue, corruptEvent);

    assertThat(closedByCaller.get()).isTrue();
    verify(client).disconnect();
    assertThat(failure.get())
        .isInstanceOf(SQLException.class)
        .isNotInstanceOf(SQLTransientConnectionException.class);
    assertThat(queue.failure()).isSameAs(failure.get());
  }

  @Test
  void failsClosedInsteadOfShiftingColumnsWhenBinlogRowImageDriftsToMinimalAtRuntime()
      throws Exception {
    io.github.aandreakis.dblog.core.schema.TableSchema schema =
        io.github.aandreakis.dblog.core.schema.TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("mysql-source", "appdb", "items"),
            List.of(
                new io.github.aandreakis.dblog.core.schema.ColumnDefinition(
                    "id",
                    "bigint",
                    io.github.aandreakis.dblog.core.schema.NeutralColumnType.INTEGER,
                    true,
                    false),
                new io.github.aandreakis.dblog.core.schema.ColumnDefinition(
                    "a",
                    "varchar(64)",
                    io.github.aandreakis.dblog.core.schema.NeutralColumnType.STRING,
                    false,
                    true),
                new io.github.aandreakis.dblog.core.schema.ColumnDefinition(
                    "b",
                    "varchar(64)",
                    io.github.aandreakis.dblog.core.schema.NeutralColumnType.STRING,
                    false,
                    true),
                new io.github.aandreakis.dblog.core.schema.ColumnDefinition(
                    "c_ignored",
                    "geometry",
                    io.github.aandreakis.dblog.core.schema.NeutralColumnType.UNSUPPORTED,
                    false,
                    true)),
            TX_TIME);

    // Simulate runtime SET GLOBAL binlog_row_image=MINIMAL where column b (index 2) is omitted
    // from after-image while trailing ignored column c_ignored (index 3) is present:
    // includedColumns={0, 1, 3}, compacted array length is 3 == requiredTupleWidth!
    com.github.shyiko.mysql.binlog.event.UpdateRowsEventData updateData =
        new com.github.shyiko.mysql.binlog.event.UpdateRowsEventData();
    updateData.setTableId(7L);
    updateData.setIncludedColumnsBeforeUpdate(bitSetOf(0, 1, 2, 3));
    updateData.setIncludedColumns(bitSetOf(0, 1, 3));
    updateData.setRows(
        List.of(
            java.util.Map.entry(
                new java.io.Serializable[] {1L, "oldA", "oldB", "oldC"},
                new java.io.Serializable[] {1L, "newA", "LEAKED_C_IGNORED"})));

    BinaryLogClient client = mock(BinaryLogClient.class);
    AtomicReference<String> filename = new AtomicReference<>("mysql-bin.000001");
    AtomicReference<GtidSet> gtidSet = new AtomicReference<>();
    AtomicReference<MySqlSourcePosition> currentPosition = new AtomicReference<>();

    MySqlBinlogMessage translatedUpdate =
        translate(updateData, header(200L, TX_TIME), client, filename, gtidSet, currentPosition);
    MySqlSourcePosition pos1 = new MySqlSourcePosition("mysql-bin.000001", 100L, null);
    MySqlSourcePosition pos3 = new MySqlSourcePosition("mysql-bin.000001", 300L, null);
    java.util.ArrayDeque<MySqlBinlogMessage> messages =
        new java.util.ArrayDeque<>(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    7L,
                    "appdb",
                    "items",
                    new byte[] {8, 15, 15, 15},
                    new int[] {0, 64, 64, 64},
                    null,
                    List.of("id", "a", "b", "c_ignored"),
                    List.of(0),
                    null,
                    List.of(),
                    List.of(),
                    pos1,
                    TX_TIME),
                translatedUpdate,
                new MySqlBinlogMessage.Commit("xid-1", pos3, TX_TIME)));

    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "run-1",
            "mysql-binlog",
            "mysql-source",
            List.of(schema),
            new MySqlBinlogStream() {
              @Override
              public java.util.Optional<MySqlBinlogMessage> readMessage() {
                return java.util.Optional.ofNullable(messages.pollFirst());
              }

              @Override
              public void close() {}
            });

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(SourceRequiresFullDumpException.class)
        .hasMessageContaining("binlog_row_image");
  }

  @Test
  void translatesWriteUpdateAndDeleteRowIncludedColumnsBitSets() throws Exception {
    BinaryLogClient client = mock(BinaryLogClient.class);
    AtomicReference<String> filename = new AtomicReference<>("mysql-bin.000001");
    AtomicReference<GtidSet> gtidSet = new AtomicReference<>();
    AtomicReference<MySqlSourcePosition> currentPosition = new AtomicReference<>();

    com.github.shyiko.mysql.binlog.event.WriteRowsEventData writeData =
        new com.github.shyiko.mysql.binlog.event.WriteRowsEventData();
    writeData.setTableId(7L);
    writeData.setIncludedColumns(bitSetOf(0, 1, 2));
    writeData.setRows(List.<java.io.Serializable[]>of(new java.io.Serializable[] {1L, "a", "b"}));

    com.github.shyiko.mysql.binlog.event.UpdateRowsEventData updateData =
        new com.github.shyiko.mysql.binlog.event.UpdateRowsEventData();
    updateData.setTableId(7L);
    updateData.setIncludedColumnsBeforeUpdate(bitSetOf(0, 1));
    updateData.setIncludedColumns(bitSetOf(0, 2));
    updateData.setRows(
        List.of(
            java.util.Map.entry(
                new java.io.Serializable[] {1L, "a"}, new java.io.Serializable[] {1L, "b"})));

    com.github.shyiko.mysql.binlog.event.DeleteRowsEventData deleteData =
        new com.github.shyiko.mysql.binlog.event.DeleteRowsEventData();
    deleteData.setTableId(7L);
    deleteData.setIncludedColumns(bitSetOf(0, 2));
    deleteData.setRows(List.<java.io.Serializable[]>of(new java.io.Serializable[] {1L, "b"}));

    MySqlBinlogMessage.WriteRows writeMsg =
        (MySqlBinlogMessage.WriteRows)
            translate(writeData, header(101L, TX_TIME), client, filename, gtidSet, currentPosition);
    MySqlBinlogMessage.UpdateRows updateMsg =
        (MySqlBinlogMessage.UpdateRows)
            translate(
                updateData, header(102L, TX_TIME), client, filename, gtidSet, currentPosition);
    MySqlBinlogMessage.DeleteRows deleteMsg =
        (MySqlBinlogMessage.DeleteRows)
            translate(
                deleteData, header(103L, TX_TIME), client, filename, gtidSet, currentPosition);

    assertThat(writeMsg.includedColumns()).isEqualTo(bitSetOf(0, 1, 2));
    assertThat(updateMsg.includedColumnsBeforeUpdate()).isEqualTo(bitSetOf(0, 1));
    assertThat(updateMsg.includedColumns()).isEqualTo(bitSetOf(0, 2));
    assertThat(deleteMsg.includedColumns()).isEqualTo(bitSetOf(0, 2));
  }

  @Test
  void classifiesError1236ByMessageIntoFullDumpTransientOrPlainSqlException() {
    List<String> fullDumpMessages =
        List.of(
            "Cannot replicate because the master purged required binary logs",
            "The replica is connecting using CHANGE REPLICATION SOURCE TO SOURCE_AUTO_POSITION = 1,"
                + " but the source has purged binary logs containing GTIDs that the replica requires",
            "Could not find first log file name in binary log index file",
            "Client requested source to start replication from position > file size",
            "Client requested master to start replication from impossible position");
    for (String message : fullDumpMessages) {
      Exception classified =
          JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
              new ServerException(message, 1236, "HY000"),
              "MySQL binlog stream communication failure");
      assertThat(classified)
          .as("1236 purged/missing message must require full dump: %s", message)
          .isInstanceOf(SourceRequiresFullDumpException.class);
      assertThat(RuntimeFailureClassifier.classifySource(classified))
          .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
    }

    List<String> transientMessages =
        List.of(
            "A replica with the same server_uuid/server_id as this replica has connected to the source",
            "A slave with the same server_uuid/server_id as this slave has connected to the master",
            "The source has killed the dump thread");
    for (String message : transientMessages) {
      Exception classified =
          JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
              new ServerException(message, 1236, "HY000"),
              "MySQL binlog stream communication failure");
      assertThat(classified)
          .as("1236 eviction/kill message must be retryable transient: %s", message)
          .isInstanceOf(SQLTransientConnectionException.class);
      assertThat(RuntimeFailureClassifier.classifySource(classified))
          .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
    }

    Exception packetError =
        JdbcMySqlBinlogStreamFactory.classifyStreamFailure(
            new ServerException(
                "log event entry exceeded max_allowed_packet; Increase max_allowed_packet on source",
                1236,
                "HY000"),
            "MySQL binlog stream communication failure");
    assertThat(packetError)
        .isInstanceOf(SQLException.class)
        .isNotInstanceOf(SourceRequiresFullDumpException.class)
        .isNotInstanceOf(SQLTransientConnectionException.class);
    assertThat(RuntimeFailureClassifier.classifySource(packetError))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void communicationAndTranslationFailuresUpgradeGenericDisconnectForNonTransientErrors()
      throws Exception {
    AtomicReference<Exception> failureRef = new AtomicReference<>();
    BoundedSourceEventQueue<MySqlBinlogMessage> queue = new BoundedSourceEventQueue<>("mysql", 8);
    SQLTransientConnectionException genericDisconnect =
        new SQLTransientConnectionException("MySQL binlog stream disconnected unexpectedly");
    JdbcMySqlBinlogStreamFactory.recordStreamFailure(failureRef, queue, genericDisconnect, false);

    JdbcMySqlBinlogStreamFactory.handleCommunicationFailure(
        failureRef, queue, new IdentityVerificationException("TLS hostname mismatch"));
    assertThat(failureRef.get())
        .isInstanceOf(SQLException.class)
        .isNotInstanceOf(SQLTransientConnectionException.class);
    assertThat(RuntimeFailureClassifier.classifySource(failureRef.get()))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
    assertThat(queue.failure()).isNotNull();

    AtomicReference<Exception> translationFailureRef = new AtomicReference<>();
    BoundedSourceEventQueue<MySqlBinlogMessage> translationQueue =
        new BoundedSourceEventQueue<>("mysql", 8);
    BinaryLogClient client = mock(BinaryLogClient.class);
    AtomicBoolean closedByCaller = new AtomicBoolean(false);
    JdbcMySqlBinlogStreamFactory.recordStreamFailure(
        translationFailureRef, translationQueue, genericDisconnect, false);

    JdbcMySqlBinlogStreamFactory.handleEventTranslationFailure(
        client,
        closedByCaller,
        translationFailureRef,
        translationQueue,
        new IllegalStateException("unexpected event shape"));
    assertThat(closedByCaller.get()).isTrue();
    verify(client).disconnect();
    assertThat(translationFailureRef.get())
        .isInstanceOf(SQLException.class)
        .isNotInstanceOf(SQLTransientConnectionException.class);
    assertThat(RuntimeFailureClassifier.classifySource(translationFailureRef.get()))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
    assertThat(translationQueue.failure()).isNotNull();
  }

  @Test
  void eventDeserializerPreservesMicrosecondPrecisionForTemporalV2WirePayloads() throws Exception {
    com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer deserializer =
        JdbcMySqlBinlogStreamFactory.createEventDeserializer();
    // Feed a synthetic TableMap + WriteRows binary block with DATETIME_V2(6), TIMESTAMP_V2(6),
    // and TIME_V2(6) to verify DATE_AND_TIME_AS_LONG_MICRO preserves sub-millisecond microseconds.
    com.github.shyiko.mysql.binlog.event.TableMapEventData tableMap =
        new com.github.shyiko.mysql.binlog.event.TableMapEventData();
    tableMap.setTableId(7L);
    tableMap.setDatabase("appdb");
    tableMap.setTable("micro_t");
    tableMap.setColumnTypes(
        new byte[] {
          (byte) com.github.shyiko.mysql.binlog.event.deserialization.ColumnType.DATETIME_V2.getCode(),
          (byte) com.github.shyiko.mysql.binlog.event.deserialization.ColumnType.TIMESTAMP_V2.getCode(),
          (byte) com.github.shyiko.mysql.binlog.event.deserialization.ColumnType.TIME_V2.getCode()
        });
    tableMap.setColumnMetadata(new int[] {6, 6, 6});
    tableMap.setColumnNullability(new BitSet());

    java.lang.reflect.Field tableMapField =
        com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer.class
            .getDeclaredField("tableMapEventByTableId");
    tableMapField.setAccessible(true);
    @SuppressWarnings("unchecked")
    java.util.Map<Long, com.github.shyiko.mysql.binlog.event.TableMapEventData> tableMapById =
        (java.util.Map<Long, com.github.shyiko.mysql.binlog.event.TableMapEventData>)
            tableMapField.get(deserializer);
    tableMapById.put(7L, tableMap);

    // Encode EXT_WRITE_ROWS payload:
    // tableId (6 bytes LE) = 7, flags (2 bytes) = 0, extraDataLen (2 bytes) = 2 (no extra data),
    // numColumns (packed int) = 3, includedColumns (1 byte) = 0x07, nullBitmap (1 byte) = 0x00,
    // DATETIME_V2(6): 2026-01-15 12:34:56.123456 (5 bytes BE + 3 bytes BE fsp)
    // TIMESTAMP_V2(6): 2026-01-15T10:00:00.654321Z (4 bytes BE secs + 3 bytes BE fsp)
    // TIME_V2(6): 12:34:56.123456 (3 bytes BE + 3 bytes BE fsp)
    java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
    bytes.write(new byte[] {7, 0, 0, 0, 0, 0}); // tableId
    bytes.write(new byte[] {0, 0}); // flags
    bytes.write(new byte[] {2, 0}); // extraDataLength = 2 (empty)
    bytes.write(3); // column count
    bytes.write(0x07); // includedColumns bitmap
    bytes.write(0x00); // null bitmap

    // DATETIME_V2: sign=1 (bit 39), ym=(2026*13+1)=26339 (bits 22..38), day=15 (bits 17..21),
    // hour=12 (bits 12..16), min=34 (bits 6..11), sec=56 (bits 0..5).
    long dtPacked =
        (1L << 39)
            | ((2026L * 13L + 1L) << 22)
            | (15L << 17)
            | (12L << 12)
            | (34L << 6)
            | 56L;
    for (int shift = 32; shift >= 0; shift -= 8) {
      bytes.write((int) ((dtPacked >>> shift) & 0xFF));
    }
    int dtFsp = 123_456;
    bytes.write((dtFsp >>> 16) & 0xFF);
    bytes.write((dtFsp >>> 8) & 0xFF);
    bytes.write(dtFsp & 0xFF);

    long tsSec = Instant.parse("2026-01-15T10:00:00Z").getEpochSecond();
    bytes.write((int) ((tsSec >>> 24) & 0xFF));
    bytes.write((int) ((tsSec >>> 16) & 0xFF));
    bytes.write((int) ((tsSec >>> 8) & 0xFF));
    bytes.write((int) (tsSec & 0xFF));
    int tsFsp = 654_321;
    bytes.write((tsFsp >>> 16) & 0xFF);
    bytes.write((tsFsp >>> 8) & 0xFF);
    bytes.write(tsFsp & 0xFF);

    // TIME_V2: sign=1 (bit 23), unused=0 (bit 22), hour=12 (bits 12..21), min=34 (bits 6..11),
    // sec=56 (bits 0..5).
    long timePacked = (1L << 23) | (12L << 12) | (34L << 6) | 56L;
    bytes.write((int) ((timePacked >>> 16) & 0xFF));
    bytes.write((int) ((timePacked >>> 8) & 0xFF));
    bytes.write((int) (timePacked & 0xFF));
    bytes.write((dtFsp >>> 16) & 0xFF);
    bytes.write((dtFsp >>> 8) & 0xFF);
    bytes.write(dtFsp & 0xFF);

    com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer<?> rowDeserializer =
        deserializer.getEventDataDeserializer(
            com.github.shyiko.mysql.binlog.event.EventType.EXT_WRITE_ROWS);
    com.github.shyiko.mysql.binlog.event.WriteRowsEventData data =
        (com.github.shyiko.mysql.binlog.event.WriteRowsEventData)
            rowDeserializer.deserialize(
                new com.github.shyiko.mysql.binlog.io.ByteArrayInputStream(bytes.toByteArray()));

    java.io.Serializable[] row = data.getRows().getFirst();
    assertThat(row[0])
        .isEqualTo(
            Instant.parse("2026-01-15T12:34:56Z").getEpochSecond() * 1_000_000L + 123_456L);
    assertThat(row[1])
        .isEqualTo(tsSec * 1_000_000L + 654_321L);
    assertThat(row[2])
        .isEqualTo(((12L * 3600L + 34L * 60L + 56L) * 1_000_000L) + 123_456L);
  }

  @Test
  void recordInitialConnectedPositionIsImmutableAcrossSubsequentEventsAndGtidSetIsThreadSafe()
      throws Exception {
    BinaryLogClient client = mock(BinaryLogClient.class);
    when(client.getBinlogFilename()).thenReturn("mysql-bin.000001");
    when(client.getBinlogPosition()).thenReturn(120L);

    AtomicReference<String> currentFilename = new AtomicReference<>();
    AtomicReference<GtidSet> currentGtidSet =
        new AtomicReference<>(new GtidSet("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-5"));
    Object gtidSetLock = new Object();
    AtomicReference<MySqlSourcePosition> currentPosition = new AtomicReference<>();
    AtomicReference<MySqlSourcePosition> initialConnectedPosition = new AtomicReference<>();

    JdbcMySqlBinlogStreamFactory.recordInitialConnectedPosition(
        client,
        currentFilename,
        currentGtidSet,
        gtidSetLock,
        currentPosition,
        initialConnectedPosition);

    MySqlSourcePosition expectedInitial =
        new MySqlSourcePosition(
            "mysql-bin.000001", 120L, "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-5");
    assertThat(initialConnectedPosition.get()).isEqualTo(expectedInitial);
    assertThat(currentPosition.get()).isEqualTo(expectedInitial);
    assertThat(currentFilename.get()).isEqualTo("mysql-bin.000001");

    // Subsequent ROTATE and GTID events advance currentFilename and currentPosition without
    // mutating initialConnectedPosition.
    com.github.shyiko.mysql.binlog.event.RotateEventData rotate =
        new com.github.shyiko.mysql.binlog.event.RotateEventData();
    rotate.setBinlogFilename("mysql-bin.000002");
    rotate.setBinlogPosition(4L);
    EventHeaderV4 rotateHeader = new EventHeaderV4();
    rotateHeader.setNextPosition(4L);
    rotateHeader.setTimestamp(TX_TIME.toEpochMilli());
    Event rotateEvent = new Event(rotateHeader, rotate);
    JdbcMySqlBinlogStreamFactory.translate(
        rotateEvent, client, currentFilename, currentGtidSet, currentPosition, gtidSetLock);

    GtidEventData gtidEventData =
        new GtidEventData(
            MySqlGtid.fromString("24bc785e-9d1b-11ee-b9d1-0242ac120002:6"),
            (byte) 0,
            0L,
            0L,
            0L,
            0L,
            0L,
            0,
            0);
    EventHeaderV4 gtidHeader = new EventHeaderV4();
    gtidHeader.setNextPosition(200L);
    gtidHeader.setTimestamp(TX_TIME.toEpochMilli());
    Event gtidEvent = new Event(gtidHeader, gtidEventData);
    JdbcMySqlBinlogStreamFactory.translate(
        gtidEvent, client, currentFilename, currentGtidSet, currentPosition, gtidSetLock);

    assertThat(currentFilename.get()).isEqualTo("mysql-bin.000002");
    assertThat(currentPosition.get().binlogFilename()).isEqualTo("mysql-bin.000002");
    assertThat(initialConnectedPosition.get()).isEqualTo(expectedInitial);

    // Concurrent GTID updates and reads under gtidSetLock must never throw CME.
    AtomicReference<Throwable> threadError = new AtomicReference<>();
    Thread writer =
        new Thread(
            () -> {
              try {
                for (int seq = 7; seq <= 300; seq++) {
                  GtidEventData gd =
                      new GtidEventData(
                          MySqlGtid.fromString(
                              "24bc785e-9d1b-11ee-b9d1-0242ac120002:" + seq),
                          (byte) 0,
                          0L,
                          0L,
                          0L,
                          0L,
                          0L,
                          0,
                          0);
                  EventHeaderV4 hdr = new EventHeaderV4();
                  hdr.setNextPosition(200L + seq);
                  hdr.setTimestamp(TX_TIME.toEpochMilli());
                  Event ev = new Event(hdr, gd);
                  JdbcMySqlBinlogStreamFactory.translate(
                      ev, client, currentFilename, currentGtidSet, currentPosition, gtidSetLock);
                }
              } catch (Throwable ex) {
                threadError.set(ex);
              }
            });
    writer.start();
    for (int i = 0; i < 300; i++) {
      String snapshot =
          JdbcMySqlBinlogStreamFactory.gtidStateValue(currentGtidSet, gtidSetLock);
      assertThat(snapshot).isNotBlank();
    }
    writer.join(5000L);
    assertThat(threadError.get()).isNull();
  }

  @Test
  void translatesUndecodableEventTypesIntoUnsupportedEventWithoutAdvancingPosition()
      throws Exception {
    for (com.github.shyiko.mysql.binlog.event.EventType eventType :
        List.of(
            com.github.shyiko.mysql.binlog.event.EventType.TRANSACTION_PAYLOAD,
            com.github.shyiko.mysql.binlog.event.EventType.PARTIAL_UPDATE_ROWS_EVENT,
            com.github.shyiko.mysql.binlog.event.EventType.UNKNOWN)) {
      BinaryLogClient client = mock(BinaryLogClient.class);
      AtomicReference<String> currentFilename = new AtomicReference<>("mysql-bin.000007");
      AtomicReference<GtidSet> currentGtidSet =
          new AtomicReference<>(new GtidSet("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-9"));
      MySqlSourcePosition before =
          new MySqlSourcePosition(
              "mysql-bin.000007", 400L, "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-9");
      AtomicReference<MySqlSourcePosition> currentPosition = new AtomicReference<>(before);
      EventHeaderV4 header = header(500L, TX_TIME);
      when(header.getEventType()).thenReturn(eventType);
      // TRANSACTION_PAYLOAD carries data; PARTIAL_UPDATE_ROWS_EVENT and UNKNOWN arrive with none.
      EventData data =
          eventType == com.github.shyiko.mysql.binlog.event.EventType.TRANSACTION_PAYLOAD
              ? new com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData()
              : null;

      MySqlBinlogMessage translated =
          translate(data, header, client, currentFilename, currentGtidSet, currentPosition);

      assertThat(translated)
          .as("event type %s", eventType)
          .isInstanceOf(MySqlBinlogMessage.UnsupportedEvent.class);
      MySqlBinlogMessage.UnsupportedEvent unsupported =
          (MySqlBinlogMessage.UnsupportedEvent) translated;
      assertThat(unsupported.eventTypeName()).isEqualTo(eventType.name());
      assertThat(unsupported.position())
          .isEqualTo(
              new MySqlSourcePosition(
                  "mysql-bin.000007", 500L, "24bc785e-9d1b-11ee-b9d1-0242ac120002:1-9"));
      assertThat(unsupported.eventTimestamp()).isEqualTo(TX_TIME);
      assertThat(currentPosition.get()).isEqualTo(before);
      assertThat(currentGtidSet.get().toString())
          .isEqualTo("24bc785e-9d1b-11ee-b9d1-0242ac120002:1-9");
    }
  }

  @Test
  void keepsIgnoringHarmlessEventTypesThatCarryNoDecodedData() throws Exception {
    for (com.github.shyiko.mysql.binlog.event.EventType eventType :
        List.of(
            com.github.shyiko.mysql.binlog.event.EventType.HEARTBEAT,
            com.github.shyiko.mysql.binlog.event.EventType.ANONYMOUS_GTID,
            com.github.shyiko.mysql.binlog.event.EventType.STOP,
            com.github.shyiko.mysql.binlog.event.EventType.IGNORABLE,
            com.github.shyiko.mysql.binlog.event.EventType.TRANSACTION_CONTEXT,
            com.github.shyiko.mysql.binlog.event.EventType.VIEW_CHANGE)) {
      EventHeaderV4 header = header(500L, TX_TIME);
      when(header.getEventType()).thenReturn(eventType);
      AtomicReference<MySqlSourcePosition> currentPosition = new AtomicReference<>();

      assertThat(
              translate(
                  null,
                  header,
                  mock(BinaryLogClient.class),
                  new AtomicReference<>("mysql-bin.000007"),
                  new AtomicReference<>(),
                  currentPosition))
          .as("event type %s", eventType)
          .isNull();
      assertThat(currentPosition.get()).isNull();
    }
  }

  @Test
  void decidesExplicitlyForEveryConnectorEventType() {
    java.util.Set<com.github.shyiko.mysql.binlog.event.EventType> failClosed =
        java.util.EnumSet.noneOf(com.github.shyiko.mysql.binlog.event.EventType.class);
    for (com.github.shyiko.mysql.binlog.event.EventType eventType :
        com.github.shyiko.mysql.binlog.event.EventType.values()) {
      if (JdbcMySqlBinlogStreamFactory.failsClosed(eventType)) {
        failClosed.add(eventType);
      }
    }

    assertThat(failClosed)
        .contains(
            com.github.shyiko.mysql.binlog.event.EventType.UNKNOWN,
            com.github.shyiko.mysql.binlog.event.EventType.TRANSACTION_PAYLOAD,
            com.github.shyiko.mysql.binlog.event.EventType.PARTIAL_UPDATE_ROWS_EVENT)
        .doesNotContain(
            com.github.shyiko.mysql.binlog.event.EventType.QUERY,
            com.github.shyiko.mysql.binlog.event.EventType.ROTATE,
            com.github.shyiko.mysql.binlog.event.EventType.TABLE_MAP,
            com.github.shyiko.mysql.binlog.event.EventType.WRITE_ROWS,
            com.github.shyiko.mysql.binlog.event.EventType.UPDATE_ROWS,
            com.github.shyiko.mysql.binlog.event.EventType.DELETE_ROWS,
            com.github.shyiko.mysql.binlog.event.EventType.EXT_WRITE_ROWS,
            com.github.shyiko.mysql.binlog.event.EventType.EXT_UPDATE_ROWS,
            com.github.shyiko.mysql.binlog.event.EventType.EXT_DELETE_ROWS,
            com.github.shyiko.mysql.binlog.event.EventType.XID,
            com.github.shyiko.mysql.binlog.event.EventType.GTID,
            com.github.shyiko.mysql.binlog.event.EventType.XA_PREPARE,
            com.github.shyiko.mysql.binlog.event.EventType.FORMAT_DESCRIPTION,
            com.github.shyiko.mysql.binlog.event.EventType.PREVIOUS_GTIDS,
            com.github.shyiko.mysql.binlog.event.EventType.HEARTBEAT,
            com.github.shyiko.mysql.binlog.event.EventType.ROWS_QUERY,
            com.github.shyiko.mysql.binlog.event.EventType.ANONYMOUS_GTID);
  }

  private static MySqlBinlogMessage translate(
      EventData data,
      EventHeaderV4 header,
      BinaryLogClient client,
      AtomicReference<String> currentFilename,
      AtomicReference<GtidSet> currentGtidSet,
      AtomicReference<MySqlSourcePosition> currentPosition)
      throws Exception {
    Event event = mock(Event.class);
    when(event.getData()).thenReturn(data);
    when(event.getHeader()).thenReturn(header);
    Method method =
        JdbcMySqlBinlogStreamFactory.class.getDeclaredMethod(
            "translate",
            Event.class,
            BinaryLogClient.class,
            AtomicReference.class,
            AtomicReference.class,
            AtomicReference.class);
    method.setAccessible(true);
    try {
      return (MySqlBinlogMessage)
          method.invoke(null, event, client, currentFilename, currentGtidSet, currentPosition);
    } catch (InvocationTargetException ex) {
      Throwable cause = ex.getCause();
      if (cause instanceof Exception exception) {
        throw exception;
      }
      if (cause instanceof Error error) {
        throw error;
      }
      throw ex;
    }
  }

  private static EventHeaderV4 header(long nextPosition, Instant timestamp) {
    EventHeaderV4 header = mock(EventHeaderV4.class);
    when(header.getNextPosition()).thenReturn(nextPosition);
    when(header.getTimestamp()).thenReturn(timestamp.toEpochMilli());
    return header;
  }

  private static BitSet bitSetOf(int... indexes) {
    BitSet bitSet = new BitSet();
    for (int index : indexes) {
      bitSet.set(index);
    }
    return bitSet;
  }
}
