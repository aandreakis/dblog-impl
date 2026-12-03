package io.github.aandreakis.dblog.sink.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TimeZone;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class JdbcApplyChangeEventSinkTests {
  @Test
  void filtersPureControlEventsWithoutOpeningAConnection() throws Exception {
    java.util.concurrent.atomic.AtomicInteger openCalls = new java.util.concurrent.atomic.AtomicInteger();

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:control-events-only",
            () -> {
              openCalls.incrementAndGet();
              return mock(Connection.class);
            },
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(
          List.of(
              controlEvent(new TableId("app", "demo", "sample_orders"), OperationType.WATERMARK),
              controlEvent(new TableId("app", "demo", "sample_orders"), OperationType.HEARTBEAT)));
    }

    assertThat(openCalls).hasValue(0);
  }

  @Test
  void buildsPostgresPreparedStatementsWithOnConflictApplyShape() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement upsertStatement = mock(PreparedStatement.class);
    PreparedStatement deleteStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(upsertStatement.getConnection()).thenReturn(connection);
    when(deleteStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(upsertStatement, deleteStatement);
    when(upsertStatement.executeBatch()).thenReturn(new int[] {1, 1});
    when(deleteStatement.executeBatch()).thenReturn(new int[] {1});

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:postgres-sql-shape",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(
          List.of(
              upsertEvent(new TableId("app", "demo", "sample_orders"), CaptureOrigin.LOG, 1L, "alice", "NEW"),
              upsertEvent(new TableId("app", "demo", "sample_orders"), CaptureOrigin.SELECT, 1L, "alice", "SHIPPED"),
              deleteEvent(new TableId("app", "demo", "sample_orders"), 1L)));
    }

    org.mockito.ArgumentCaptor<String> sqlCaptor = org.mockito.ArgumentCaptor.forClass(String.class);
    verify(connection, times(2)).prepareStatement(sqlCaptor.capture());
    assertThat(sqlCaptor.getAllValues().get(0))
        .contains("INSERT INTO \"demo\".\"sample_orders\"")
        .contains("ON CONFLICT (\"id\") DO UPDATE SET")
        .contains("\"customer_name\" = EXCLUDED.\"customer_name\"");
    assertThat(sqlCaptor.getAllValues().get(1))
        .isEqualTo("DELETE FROM \"demo\".\"sample_orders\" WHERE \"id\" = ?");
  }

  @Test
  void appliesUpsertsAndDeletesUsingMySqlDialect() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement upsertStatement = mock(PreparedStatement.class);
    PreparedStatement deleteStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(upsertStatement.getConnection()).thenReturn(connection);
    when(deleteStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(upsertStatement, deleteStatement);
    when(upsertStatement.executeBatch()).thenReturn(new int[] {1, 1});
    when(deleteStatement.executeBatch()).thenReturn(new int[] {1});

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.MYSQL,
            "org.h2.Driver",
            "jdbc:h2:mem:mysql-sql-shape",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("mysql_source", "app", "sample_orders")))) {
      sink.appendEvents(
          List.of(
              upsertEvent(new TableId("mysql_source", "app", "sample_orders"), CaptureOrigin.LOG, 1L, "bob", "NEW"),
              upsertEvent(new TableId("mysql_source", "app", "sample_orders"), CaptureOrigin.LOG, 1L, "bob", "DONE"),
              deleteEvent(new TableId("mysql_source", "app", "sample_orders"), 1L)));
    }

    org.mockito.ArgumentCaptor<String> sqlCaptor = org.mockito.ArgumentCaptor.forClass(String.class);
    verify(connection, times(2)).prepareStatement(sqlCaptor.capture());
    assertThat(sqlCaptor.getAllValues().get(0))
        .contains("INSERT INTO `app`.`sample_orders`")
        .contains("VALUES (?, ?, ?, ?) AS __dblog_new_row ON DUPLICATE KEY UPDATE")
        .contains("`customer_name` = __dblog_new_row.`customer_name`")
        .contains("`status` = __dblog_new_row.`status`");
    assertThat(sqlCaptor.getAllValues().get(1))
        .isEqualTo("DELETE FROM `app`.`sample_orders` WHERE `id` = ?");
  }

  @Test
  void batchesContiguousCompatibleStatementsThroughPreparedStatement() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(org.mockito.ArgumentMatchers.anyString()))
        .thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:prepared-batch",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(
          List.of(
              upsertEvent(new TableId("app", "demo", "sample_orders"), CaptureOrigin.LOG, 1L, "alice", "NEW"),
              upsertEvent(new TableId("app", "demo", "sample_orders"), CaptureOrigin.LOG, 2L, "bob", "NEW")));
    }

    verify(connection).setAutoCommit(false);
    verify(connection).commit();
    verify(connection).setAutoCommit(true);
    verify(connection, times(1)).prepareStatement(org.mockito.ArgumentMatchers.anyString());
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement, times(1)).executeBatch();
  }

  @Test
  void splitsInterleavedDuplicatePrimaryKeysAcrossSequentialBatchesInSourceOrder()
      throws Exception {
    // During a watermark window the same PK can legitimately appear in one sink batch as
    // a LOG-origin event and a later SELECT-origin refresh row. Postgres 15+ rejects an
    // INSERT...ON CONFLICT DO UPDATE where the same conflict target row would be affected
    // twice in a single batch ("ON CONFLICT DO UPDATE command cannot affect row a second
    // time"). Splitting into sequential batches whenever an already-seen PK reoccurs keeps
    // every batch duplicate-free without reordering intervening keys.
    Connection connection = mockBatchCapableConnection();
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    TableId tableId = new TableId("app", "demo", "sample_orders");
    Instant earlier = Instant.parse("2026-03-28T12:00:00Z");
    Instant later = Instant.parse("2026-03-28T12:00:05Z");

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:pk-dedup-pair",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(
          List.of(
              upsertEvent(tableId, CaptureOrigin.LOG, 1L, "alice", "NEW", earlier),
              upsertEvent(tableId, CaptureOrigin.LOG, 2L, "bob", "NEW", earlier),
              upsertEvent(tableId, CaptureOrigin.SELECT, 1L, "alice", "SHIPPED", later),
              upsertEvent(tableId, CaptureOrigin.SELECT, 2L, "bob", "DONE", later)));
    }

    // Batch 1 applies [PK=1(NEW), PK=2(NEW)], and Batch 2 applies [PK=1(SHIPPED), PK=2(DONE)].
    verify(preparedStatement, times(4)).addBatch();
    verify(preparedStatement, times(2)).executeBatch();
    org.mockito.InOrder inOrder = org.mockito.Mockito.inOrder(preparedStatement);
    inOrder.verify(preparedStatement).setLong(1, 1L);
    inOrder.verify(preparedStatement).setString(3, "NEW");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).setLong(1, 2L);
    inOrder.verify(preparedStatement).setString(3, "NEW");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).executeBatch();
    inOrder.verify(preparedStatement).setLong(1, 1L);
    inOrder.verify(preparedStatement).setString(3, "SHIPPED");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).setLong(1, 2L);
    inOrder.verify(preparedStatement).setString(3, "DONE");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).executeBatch();
  }

  @Test
  void collapsesTripleEventsForSamePrimaryKeyKeepingTheLastValues() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("app", "demo", "sample_orders");

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:pk-dedup-triple",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(
          List.of(
              upsertEvent(tableId, CaptureOrigin.LOG, 1L, "alice-v1", "NEW"),
              upsertEvent(tableId, CaptureOrigin.LOG, 1L, "alice-v2", "PROCESSING"),
              upsertEvent(tableId, CaptureOrigin.SELECT, 1L, "alice-v3", "SHIPPED")));
    }

    verify(preparedStatement, times(1)).addBatch();
    verify(preparedStatement, times(1)).executeBatch();
    verify(preparedStatement).setString(2, "alice-v3");
    verify(preparedStatement).setString(3, "SHIPPED");
    org.mockito.Mockito.verify(preparedStatement, org.mockito.Mockito.never())
        .setString(2, "alice-v1");
    org.mockito.Mockito.verify(preparedStatement, org.mockito.Mockito.never())
        .setString(2, "alice-v2");
  }

  @Test
  void doesNotCollapseDistinctPrimaryKeysWithinOneBatch() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1, 1});

    TableId tableId = new TableId("app", "demo", "sample_orders");

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:pk-dedup-unique",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(
          List.of(
              upsertEvent(tableId, CaptureOrigin.LOG, 1L, "alice", "NEW"),
              upsertEvent(tableId, CaptureOrigin.LOG, 2L, "bob", "NEW"),
              upsertEvent(tableId, CaptureOrigin.LOG, 3L, "carol", "NEW")));
    }

    verify(preparedStatement, times(3)).addBatch();
    verify(preparedStatement, times(1)).executeBatch();
  }

  @Test
  void bindsArrayBackedOrderedRowsWithoutRepeatedMapShapeAssumptions() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("app", "demo", "sample_orders");
    ChangeEvent orderedEvent =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", 1L),
            null,
            orderedMap("id", 1L, "customer_name", "alice", "status", "NEW", "updated_at",
                Instant.parse("2026-03-28T12:00:00Z")),
            new OpaqueSourcePosition("pos:1"),
            "tx-1",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:ordered-row-binding",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(List.of(orderedEvent));
    }

    verify(preparedStatement).setLong(1, 1L);
    verify(preparedStatement).setString(2, "alice");
    verify(preparedStatement).setString(3, "NEW");
    verify(preparedStatement).setObject(4, java.time.OffsetDateTime.ofInstant(
        Instant.parse("2026-03-28T12:00:00Z"), java.time.ZoneOffset.UTC));
    verify(preparedStatement).executeBatch();
  }

  @Test
  void closeSurfacesJdbcResourceCleanupFailures() {
    JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:close-failure",
            new JdbcApplyChangeEventSink.SqlConnectionSource() {
              @Override
              public Connection open() {
                return mock(Connection.class);
              }

              @Override
              public void close() {
                throw new RuntimeException("close boom");
              }
            },
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")));

    assertThatThrownBy(sink::close)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Failed to close JDBC apply sink")
        .hasRootCauseMessage("close boom");
  }

  @Test
  void allowsNullPayloadValuesInUpsertEvents() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1});

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:null-upsert",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      Throwable failure =
          catchThrowable(
              () ->
                  sink.appendEvents(
                      List.of(
                          upsertEvent(
                              new TableId("app", "demo", "sample_orders"),
                              CaptureOrigin.SELECT,
                              1L,
                              "alice",
                              "NEW",
                              null))));
      assertThat(failure).isNull();
    }

    verify(preparedStatement).setObject(4, null);
    verify(preparedStatement).executeBatch();
  }

  @Test
  void bindsFractionalTimeThroughTheJdbc42LocalTimePath() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1});

    TimeZone originalDefault = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Europe/Berlin"));
    try {
    TableId tableId = new TableId("source", "demo", "temporal_orders");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "bigint", NeutralColumnType.INTEGER, true, 1),
                targetColumn("event_date", "date", NeutralColumnType.DATE, false, 0),
                targetColumn("event_time", "time", NeutralColumnType.TIME, false, 0),
                targetColumn("updated_at", "timestamp", NeutralColumnType.TIMESTAMP, false, 0)));

    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", 1L);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", 1L);
    LocalDate dateValue = LocalDate.parse("2026-03-29");
    LocalTime timeValue = LocalTime.parse("12:34:56.789012");
    // 02:30 on 2026-03-29 does not exist in Europe/Berlin — the clocks jump 02:00 -> 03:00.
    // Timestamp.valueOf resolves such a wall clock through the JVM default zone and silently
    // slides it forward an hour; binding the LocalDateTime itself sends the literal wall clock.
    LocalDateTime timestampValue = LocalDateTime.parse("2026-03-29T02:30:00");
    afterRow.put("event_date", dateValue);
    afterRow.put("event_time", timeValue);
    afterRow.put("updated_at", timestampValue);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.MYSQL,
            "org.h2.Driver",
            "jdbc:h2:mem:mysql-temporal-bindings",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(
          List.of(
              ChangeEventTestFixtures.fromRowMaps(
                  tableId,
                  OperationType.UPDATE,
                  CaptureOrigin.LOG,
                  primaryKey,
                  null,
                  afterRow,
                  new OpaqueSourcePosition("pos:1"),
                  "tx-1",
                  null)));
    }

    verify(statement).setObject(2, dateValue);
    verify(statement).setObject(3, timeValue);
    verify(statement).setObject(4, timestampValue);
    } finally {
      TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void doesNotToggleAutoCommitWhenConnectionIsAlreadyTransactional() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(false);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1});

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:transactional-connection",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(
          List.of(
              upsertEvent(
                  new TableId("app", "demo", "sample_orders"),
                  CaptureOrigin.LOG,
                  1L,
                  "alice",
                  "NEW")));
    }

    verify(connection, times(0)).setAutoCommit(false);
    verify(connection, times(0)).setAutoCommit(true);
    verify(connection).commit();
  }

  @Test
  void failsWhenUpsertEventHasNoAfterRow() throws Exception {
    Connection connection = mockBatchCapableConnection();
    when(connection.getAutoCommit()).thenReturn(true);
    ChangeEvent invalid =
        ChangeEventTestFixtures.fromRowMaps(
            new TableId("app", "demo", "sample_orders"),
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", 1L),
            null,
            null,
            new OpaqueSourcePosition("pos:1"),
            "tx-1",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:missing-after-row",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      assertThatThrownBy(() -> sink.appendEvents(List.of(invalid)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("requires afterRow");
    }
  }

  @Test
  void failsWhenAfterRowPrimaryKeyDoesNotMatchEventPrimaryKey() throws Exception {
    Connection connection = mockBatchCapableConnection();
    when(connection.getAutoCommit()).thenReturn(true);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", 2L);
    afterRow.put("customer_name", "alice");
    afterRow.put("status", "NEW");
    afterRow.put("updated_at", Instant.parse("2026-03-28T12:00:00Z"));
    ChangeEvent invalid =
        ChangeEventTestFixtures.fromRowMaps(
            new TableId("app", "demo", "sample_orders"),
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", 1L),
            null,
            afterRow,
            new OpaqueSourcePosition("pos:1"),
            "tx-1",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:pk-mismatch",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      assertThatThrownBy(() -> sink.appendEvents(List.of(invalid)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("primary key does not match");
    }
  }

  @Test
  void acceptsEqualBinaryPrimaryKeyContentFromDistinctArrays() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("source", "demo", "binary_accounts");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "bytea", NeutralColumnType.BINARY, true, 1),
                targetColumn("name", "text", NeutralColumnType.STRING, false, 0)));
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", new byte[] {0x01, 0x02});
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", new byte[] {0x01, 0x02});
    afterRow.put("name", "alice");
    ChangeEvent event =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            primaryKey,
            null,
            afterRow,
            new OpaqueSourcePosition("pos:binary-1"),
            "tx-binary-1",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:binary-primary-key",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(List.of(event));
    }

    verify(statement).addBatch();
    verify(statement).executeBatch();
  }

  @Test
  void failsHardWhenValueCannotBeCoercedToStrictTargetType() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);

    TableId tableId = new TableId("source", "demo", "sample_orders");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "bigint", NeutralColumnType.INTEGER, true, 1),
                targetColumn("customer_name", "integer", NeutralColumnType.INTEGER, false, 0),
                targetColumn("status", "varchar(64)", NeutralColumnType.STRING, false, 0),
                targetColumn("updated_at", "timestamp", NeutralColumnType.TIMESTAMP, false, 0)));

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:strict-target-type",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      Throwable failure =
          catchThrowable(
              () ->
                  sink.appendEvents(
                      List.of(
                          upsertEvent(tableId, CaptureOrigin.LOG, 1L, "alice", "NEW"))));
      assertThat(failure).isInstanceOf(TargetApplyContractException.class);
      TargetApplyContractException exception = (TargetApplyContractException) failure;
      assertThat(exception.failure().type())
          .isEqualTo(TargetApplyFailureType.TARGET_VALUE_COERCION_FAILED);
      assertThat(exception.failure().columnName()).isEqualTo("customer_name");
      assertThat(exception.failure().targetNeutralType()).isEqualTo(NeutralColumnType.INTEGER);
    }
  }

  @Test
  void bindsSpecializedSetterPathsForMysqlTargets() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("source", "demo", "numeric_orders");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "bigint", NeutralColumnType.INTEGER, true, 1),
                targetColumn("huge_counter", "decimal(65,0)", NeutralColumnType.INTEGER, false, 0),
                targetColumn("payload", "blob", NeutralColumnType.BINARY, false, 0),
                targetColumn("ratio", "double", NeutralColumnType.FLOAT, false, 0),
                targetColumn("happened_at", "timestamp", NeutralColumnType.TIMESTAMP, false, 0)));

    byte[] payload = new byte[] {1, 2, 3};
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", 1L);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", 1L);
    afterRow.put("huge_counter", new BigInteger("9223372036854775808"));
    afterRow.put("payload", payload);
    afterRow.put("ratio", new BigDecimal("1.25"));
    Instant happenedAt = Instant.parse("2026-03-29T12:34:56Z");
    afterRow.put("happened_at", happenedAt);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.MYSQL,
            "org.h2.Driver",
            "jdbc:h2:mem:mysql-specialized-bindings",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(
          List.of(
              ChangeEventTestFixtures.fromRowMaps(
                  tableId,
                  OperationType.UPDATE,
                  CaptureOrigin.LOG,
                  primaryKey,
                  null,
                  afterRow,
                  new OpaqueSourcePosition("pos:1"),
                  "tx-1",
                  null)));
    }

    verify(statement).setBigDecimal(eq(2), any(BigDecimal.class));
    verify(statement).setBytes(3, payload);
    verify(statement).setDouble(4, 1.25d);
    verify(statement)
        .setTimestamp(
            eq(5),
            eq(Timestamp.from(happenedAt)),
            argThat(cal -> cal != null && "UTC".equals(cal.getTimeZone().getID())));
  }

  @Test
  void bindsCompositePrimaryKeyUpsertOnPostgresWithBothKeyColumnsInOrder() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("app", "demo", "accounts_by_region");

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:composite-postgres-upsert",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(compositePkAccountsTargetMetadata(tableId)))) {
      sink.appendEvents(List.of(compositePkUpsertEvent(tableId, "acct-1", "EU", "alice")));
    }

    org.mockito.ArgumentCaptor<String> sqlCaptor = org.mockito.ArgumentCaptor.forClass(String.class);
    verify(connection).prepareStatement(sqlCaptor.capture());
    String sql = sqlCaptor.getValue();
    assertThat(sql)
        .contains("INSERT INTO \"demo\".\"accounts_by_region\"")
        .contains("ON CONFLICT (\"account_id\", \"region\") DO UPDATE SET")
        .contains("\"name\" = EXCLUDED.\"name\"");

    // Composite PK columns bind positionally in schema-declared order:
    // position 1 = account_id, position 2 = region, position 3 = name.
    verify(statement).setString(1, "acct-1");
    verify(statement).setString(2, "EU");
    verify(statement).setString(3, "alice");
  }

  @Test
  void bindsCompositePrimaryKeyDeleteOnMysqlWithBothKeyColumnsInOrder() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("mysql_source", "app", "accounts_by_region");

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.MYSQL,
            "org.h2.Driver",
            "jdbc:h2:mem:composite-mysql-delete",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(compositePkAccountsTargetMetadata(tableId)))) {
      sink.appendEvents(List.of(compositePkDeleteEvent(tableId, "acct-2", "US")));
    }

    org.mockito.ArgumentCaptor<String> sqlCaptor = org.mockito.ArgumentCaptor.forClass(String.class);
    verify(connection).prepareStatement(sqlCaptor.capture());
    assertThat(sqlCaptor.getValue())
        .isEqualTo(
            "DELETE FROM `app`.`accounts_by_region` "
                + "WHERE `account_id` = ? AND `region` = ?");

    verify(statement).setString(1, "acct-2");
    verify(statement).setString(2, "US");
  }

  @Test
  void failsWhenCompositePrimaryKeyContainsNullValue() throws Exception {
    Connection connection = mockBatchCapableConnection();
    when(connection.getAutoCommit()).thenReturn(true);

    TableId tableId = new TableId("app", "demo", "accounts_by_region");

    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("account_id", "acct-1");
    primaryKey.put("region", null); // NULL in a composite PK column
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("account_id", "acct-1");
    afterRow.put("region", null);
    afterRow.put("name", "alice");

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:composite-null-pk",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(compositePkAccountsTargetMetadata(tableId)))) {
      ChangeEvent event =
          ChangeEventTestFixtures.fromRowMaps(
              tableId,
              OperationType.UPDATE,
              CaptureOrigin.LOG,
              primaryKey,
              null,
              afterRow,
              new OpaqueSourcePosition("pos:null-pk"),
              "tx-null-pk",
              null);
      assertThatThrownBy(() -> sink.appendEvents(List.of(event)))
          .isInstanceOfAny(RuntimeException.class);
    }
  }

  @Test
  void batchesCompositePrimaryKeyUpsertsWithStableBindingOrder() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1, 1, 1});

    TableId tableId = new TableId("app", "demo", "accounts_by_region");

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:composite-batch",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(compositePkAccountsTargetMetadata(tableId)))) {
      sink.appendEvents(
          List.of(
              compositePkUpsertEvent(tableId, "acct-1", "EU", "alice"),
              compositePkUpsertEvent(tableId, "acct-2", "US", "bob"),
              compositePkUpsertEvent(tableId, "acct-3", "APAC", "carol")));
    }

    // One compiled statement, three batch rows.
    verify(connection, times(1)).prepareStatement(anyString());
    verify(statement, times(3)).addBatch();
    verify(statement, times(1)).executeBatch();

    // Composite-PK binding order stays stable across batched rows.
    verify(statement).setString(1, "acct-1");
    verify(statement).setString(2, "EU");
    verify(statement).setString(3, "alice");
    verify(statement).setString(1, "acct-2");
    verify(statement).setString(2, "US");
    verify(statement).setString(3, "bob");
    verify(statement).setString(1, "acct-3");
    verify(statement).setString(2, "APAC");
    verify(statement).setString(3, "carol");
  }

  @Test
  void collapsesScaleEquivalentBigDecimalPrimaryKeysWithinOneBatch() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1, 1});

    TableId tableId = new TableId("app", "demo", "decimal_orders");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "numeric(10,2)", NeutralColumnType.DECIMAL, true, 1),
                targetColumn("status", "varchar(64)", NeutralColumnType.STRING, false, 0)));

    ChangeEvent first =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", new BigDecimal("1.0")),
            null,
            orderedMap("id", new BigDecimal("1.0"), "status", "FIRST"),
            new OpaqueSourcePosition("pos:1"),
            "tx-1",
            null);
    ChangeEvent second =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.SELECT,
            Map.of("id", new BigDecimal("1.00")),
            null,
            orderedMap("id", new BigDecimal("1.00"), "status", "SECOND"),
            new OpaqueSourcePosition("pos:2"),
            "tx-2",
            "dump-1");
    ChangeEvent zeroFirst =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", new BigDecimal("0.0")),
            null,
            orderedMap("id", new BigDecimal("0.0"), "status", "ZERO_OLD"),
            new OpaqueSourcePosition("pos:3"),
            "tx-3",
            null);
    ChangeEvent zeroSecond =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", new BigDecimal("-0.00")),
            null,
            orderedMap("id", new BigDecimal("-0.00"), "status", "ZERO_NEW"),
            new OpaqueSourcePosition("pos:4"),
            "tx-4",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:decimal-pk-dedup",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(List.of(first, second, zeroFirst, zeroSecond));
    }

    verify(statement, times(2)).addBatch();
    verify(statement, times(1)).executeBatch();
    verify(statement).setString(2, "SECOND");
    verify(statement).setString(2, "ZERO_NEW");
    org.mockito.Mockito.verify(statement, org.mockito.Mockito.never()).setString(2, "FIRST");
    org.mockito.Mockito.verify(statement, org.mockito.Mockito.never()).setString(2, "ZERO_OLD");
  }

  @Test
  void collapsesIntegerAndLongPrimaryKeysWithinOneBatch() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("app", "demo", "sample_orders");
    ChangeEvent intEvent =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", 42),
            null,
            orderedMap(
                "id", 42,
                "customer_name", "alice-int",
                "status", "OLD",
                "updated_at", Instant.parse("2026-03-28T12:00:00Z")),
            new OpaqueSourcePosition("pos:42-int"),
            "tx-1",
            null);
    ChangeEvent longEvent =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.SELECT,
            Map.of("id", 42L),
            null,
            orderedMap(
                "id", 42L,
                "customer_name", "alice-long",
                "status", "NEW",
                "updated_at", Instant.parse("2026-03-28T12:00:01Z")),
            new OpaqueSourcePosition("pos:42-long"),
            "tx-2",
            "dump-1");

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:int-long-pk-dedup",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(sampleOrdersTargetMetadata("app", "demo", "sample_orders")))) {
      sink.appendEvents(List.of(intEvent, longEvent));
    }

    verify(statement, times(1)).addBatch();
    verify(statement, times(1)).executeBatch();
    verify(statement).setString(2, "alice-long");
    verify(statement).setString(3, "NEW");
    org.mockito.Mockito.verify(statement, org.mockito.Mockito.never()).setString(2, "alice-int");
  }

  @Test
  void preservesLastSeenOrderWhenCollapsingDuplicatePrimaryKeys() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1, 1});

    TableId tableId = new TableId("app", "demo", "nodes");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "bigint", NeutralColumnType.INTEGER, true, 1),
                targetColumn("parent_id", "bigint", NeutralColumnType.INTEGER, false, 0)));

    ChangeEvent e1 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", 1L),
            null,
            orderedMap("id", 1L, "parent_id", null),
            new OpaqueSourcePosition("pos:1"),
            "tx-1",
            null);
    ChangeEvent e2 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", 2L),
            null,
            orderedMap("id", 2L, "parent_id", 1L),
            new OpaqueSourcePosition("pos:2"),
            "tx-2",
            null);
    ChangeEvent e3 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", 1L),
            null,
            orderedMap("id", 1L, "parent_id", 2L),
            new OpaqueSourcePosition("pos:3"),
            "tx-3",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:last-seen-order",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(List.of(e1, e2, e3));
    }

    org.mockito.InOrder inOrder = org.mockito.Mockito.inOrder(statement);
    // Batch 1 preserves e1 (id=1, parent=null) before e2 (id=2, parent=1), then Batch 2 runs e3 (id=1, parent=2).
    inOrder.verify(statement).setLong(1, 1L);
    inOrder.verify(statement).addBatch();
    inOrder.verify(statement).setLong(1, 2L);
    inOrder.verify(statement).setLong(2, 1L);
    inOrder.verify(statement).addBatch();
    inOrder.verify(statement).executeBatch();
    inOrder.verify(statement).setLong(1, 1L);
    inOrder.verify(statement).setLong(2, 2L);
    inOrder.verify(statement).addBatch();
    inOrder.verify(statement).executeBatch();
  }

  @Test
  void castsPostgresEnumPrimaryKeyPredicatesOnDelete() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement deleteStatement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(deleteStatement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(deleteStatement);
    when(deleteStatement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("app", "demo", "enum_pk_orders");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "bigint", NeutralColumnType.INTEGER, true, 1),
                new JdbcApplyTargetSchemaInspector.TargetColumnMetadata(
                    "status",
                    "demo.order_status",
                    NeutralColumnType.ENUM_STRING,
                    true,
                    2,
                    false,
                    "demo",
                    "order_status",
                    "e"),
                targetColumn("label", "text", NeutralColumnType.STRING, false, 0)),
            true);

    ChangeEvent deleteEvent =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.DELETE,
            CaptureOrigin.LOG,
            orderedMap("id", 7L, "status", "OPEN"),
            orderedMap("id", 7L, "status", "OPEN", "label", "old"),
            null,
            new OpaqueSourcePosition("pos:del-enum"),
            "tx-del-enum",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:pg-enum-pk-delete",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(List.of(deleteEvent));
    }

    org.mockito.ArgumentCaptor<String> sqlCaptor = org.mockito.ArgumentCaptor.forClass(String.class);
    verify(connection).prepareStatement(sqlCaptor.capture());
    assertThat(sqlCaptor.getValue())
        .isEqualTo(
            "DELETE FROM \"demo\".\"enum_pk_orders\" "
                + "WHERE \"id\" = ? AND \"status\" = CAST(? AS \"demo\".\"order_status\")");
    verify(deleteStatement).setLong(1, 7L);
    verify(deleteStatement).setString(2, "OPEN");
  }

  @Test
  void splitsBatchesInSourceOrderWhenPrimaryKeyRepeatsAcrossInterveningKeys() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1, 1}, new int[] {1});

    TableId tableId = new TableId("app", "demo", "employees");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "bigint", NeutralColumnType.INTEGER, true, 1),
                targetColumn("manager_id", "bigint", NeutralColumnType.INTEGER, false, 0),
                targetColumn("name", "text", NeutralColumnType.STRING, false, 0)));

    ChangeEvent e1 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", 1L),
            null,
            orderedMap("id", 1L, "manager_id", null, "name", "Boss"),
            new OpaqueSourcePosition("pos:1"),
            "tx-1",
            null);
    ChangeEvent e2 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", 2L),
            null,
            orderedMap("id", 2L, "manager_id", 1L, "name", "Worker"),
            new OpaqueSourcePosition("pos:2"),
            "tx-1",
            null);
    ChangeEvent e3 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", 1L),
            null,
            orderedMap("id", 1L, "manager_id", 2L, "name", "Boss Renamed"),
            new OpaqueSourcePosition("pos:3"),
            "tx-1",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:order-preserving-split",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(List.of(e1, e2, e3));
    }

    org.mockito.InOrder inOrder = org.mockito.Mockito.inOrder(statement);
    // Batch 1: parent id=1 precedes child id=2.
    inOrder.verify(statement).setLong(1, 1L);
    inOrder.verify(statement).setString(3, "Boss");
    inOrder.verify(statement).addBatch();
    inOrder.verify(statement).setLong(1, 2L);
    inOrder.verify(statement).setLong(2, 1L);
    inOrder.verify(statement).setString(3, "Worker");
    inOrder.verify(statement).addBatch();
    inOrder.verify(statement).executeBatch();
    // Batch 2: reoccurring id=1 runs in its own subsequent batch after id=2 exists.
    inOrder.verify(statement).setLong(1, 1L);
    inOrder.verify(statement).setLong(2, 2L);
    inOrder.verify(statement).setString(3, "Boss Renamed");
    inOrder.verify(statement).addBatch();
    inOrder.verify(statement).executeBatch();
  }

  @Test
  void acceptsScaleEquivalentDecimalAfterRowPrimaryKeyAndRejectsMismatchedKey() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1});

    TableId tableId = new TableId("app", "demo", "prices");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "numeric", NeutralColumnType.DECIMAL, true, 1),
                targetColumn("status", "text", NeutralColumnType.STRING, false, 0)));

    ChangeEvent scaleOnlyEvent =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", new BigDecimal("1.0")),
            null,
            orderedMap("id", new BigDecimal("1.00"), "status", "UPDATED"),
            new OpaqueSourcePosition("pos:scale"),
            "tx-scale",
            null);
    ChangeEvent mismatchedEvent =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            Map.of("id", new BigDecimal("1.0")),
            null,
            orderedMap("id", new BigDecimal("2.0"), "status", "BAD"),
            new OpaqueSourcePosition("pos:bad"),
            "tx-bad",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:scale-pk-match",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(List.of(scaleOnlyEvent));
      verify(statement, times(1)).addBatch();
      verify(statement, times(1)).executeBatch();

      assertThatThrownBy(() -> sink.appendEvents(List.of(mismatchedEvent)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("afterRow primary key does not match event.primaryKey");
    }
  }

  @Test
  void doesNotCollideDistinctLargeLongPrimaryKeysWhenCoercedToDecimalTarget() throws Exception {
    Connection connection = mockBatchCapableConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.getAutoCommit()).thenReturn(true);
    when(statement.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenReturn(new int[] {1, 1, 1});

    TableId tableId = new TableId("app", "demo", "big_ids");
    JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata =
        new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
            tableId,
            List.of(
                targetColumn("id", "numeric(20,0)", NeutralColumnType.DECIMAL, true, 1),
                targetColumn("label", "text", NeutralColumnType.STRING, false, 0)));

    long k1 = 9_007_199_254_740_992L;
    long k2 = 9_007_199_254_740_993L;
    long k3 = Long.MAX_VALUE;
    ChangeEvent e1 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", k1),
            null,
            orderedMap("id", k1, "label", "two-to-53"),
            new OpaqueSourcePosition("pos:1"),
            "tx-1",
            null);
    ChangeEvent e2 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", k2),
            null,
            orderedMap("id", k2, "label", "two-to-53-plus-1"),
            new OpaqueSourcePosition("pos:2"),
            "tx-2",
            null);
    ChangeEvent e3 =
        ChangeEventTestFixtures.fromRowMaps(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", k3),
            null,
            orderedMap("id", k3, "label", "long-max"),
            new OpaqueSourcePosition("pos:3"),
            "tx-3",
            null);

    try (JdbcApplyChangeEventSink sink =
        new JdbcApplyChangeEventSink(
            JdbcApplyTargetDialect.POSTGRES,
            "org.h2.Driver",
            "jdbc:h2:mem:bigint-to-decimal-pk",
            () -> connection,
            TargetTableResolver.identity(),
            staticTargetSchema(metadata))) {
      sink.appendEvents(List.of(e1, e2, e3));
    }

    verify(statement, times(3)).addBatch();
    verify(statement, times(1)).executeBatch();
    verify(statement).setBigDecimal(1, new BigDecimal("9007199254740992"));
    verify(statement).setBigDecimal(1, new BigDecimal("9007199254740993"));
    verify(statement).setBigDecimal(1, new BigDecimal("9223372036854775807"));
  }

  private static JdbcApplyTargetSchemaInspector.TargetTableMetadata compositePkAccountsTargetMetadata(
      TableId tableId) {
    return new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
        tableId,
        List.of(
            targetColumn("account_id", "varchar(32)", NeutralColumnType.STRING, true, 1),
            targetColumn("region", "varchar(8)", NeutralColumnType.STRING, true, 2),
            targetColumn("name", "varchar(255)", NeutralColumnType.STRING, false, 0)));
  }

  private static ChangeEvent compositePkUpsertEvent(
      TableId tableId, String accountId, String region, String name) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("account_id", accountId);
    primaryKey.put("region", region);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("account_id", accountId);
    afterRow.put("region", region);
    afterRow.put("name", name);
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.UPDATE,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("pos:" + accountId + "/" + region),
        "tx-" + accountId + "-" + region,
        null);
  }

  private static ChangeEvent compositePkDeleteEvent(
      TableId tableId, String accountId, String region) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("account_id", accountId);
    primaryKey.put("region", region);
    LinkedHashMap<String, Object> beforeRow = new LinkedHashMap<>();
    beforeRow.put("account_id", accountId);
    beforeRow.put("region", region);
    beforeRow.put("name", "pre-delete");
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.DELETE,
        CaptureOrigin.LOG,
        primaryKey,
        beforeRow,
        null,
        new OpaqueSourcePosition("pos:delete:" + accountId + "/" + region),
        "tx-delete-" + accountId + "-" + region,
        null);
  }

  private static ChangeEvent upsertEvent(
      TableId tableId,
      CaptureOrigin captureOrigin,
      long id,
      String customerName,
      String status) {
    return upsertEvent(
        tableId, captureOrigin, id, customerName, status, Instant.parse("2026-03-28T12:00:00Z"));
  }

  private static ChangeEvent upsertEvent(
      TableId tableId,
      CaptureOrigin captureOrigin,
      long id,
      String customerName,
      String status,
      Instant updatedAt) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("customer_name", customerName);
    afterRow.put("status", status);
    afterRow.put("updated_at", updatedAt);
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.UPDATE,
        captureOrigin,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("pos:" + id),
        "tx-" + id,
        captureOrigin == CaptureOrigin.SELECT ? "dump-1" : null);
  }

  private static JdbcApplyChangeEventSink.TargetSchemaLookup staticTargetSchema(
      JdbcApplyTargetSchemaInspector.TargetTableMetadata metadata) {
    return (connection, dialect, tableId) -> Optional.of(metadata);
  }

  private static JdbcApplyTargetSchemaInspector.TargetTableMetadata sampleOrdersTargetMetadata(
      String databaseName, String schemaName, String tableName) {
    TableId tableId = new TableId(databaseName, schemaName, tableName);
    return new JdbcApplyTargetSchemaInspector.TargetTableMetadata(
        tableId,
        List.of(
            targetColumn("id", "bigint", NeutralColumnType.INTEGER, true, 1),
            targetColumn("customer_name", "varchar(255)", NeutralColumnType.STRING, false, 0),
            targetColumn("status", "varchar(64)", NeutralColumnType.STRING, false, 0),
            targetColumn("updated_at", "timestamp", NeutralColumnType.TIMESTAMP, false, 0)));
  }

  private static JdbcApplyTargetSchemaInspector.TargetColumnMetadata targetColumn(
      String name,
      String sourceType,
      NeutralColumnType neutralType,
      boolean primaryKey,
      int primaryKeyOrdinal) {
    return new JdbcApplyTargetSchemaInspector.TargetColumnMetadata(
        name, sourceType, neutralType, primaryKey, primaryKeyOrdinal, !primaryKey, null, sourceType, null);
  }

  private static ChangeEvent controlEvent(TableId tableId, OperationType operationType) {
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        operationType,
        CaptureOrigin.LOG,
        Map.of("id", 1L),
        null,
        Map.of("id", 1L),
        new OpaqueSourcePosition("pos:control"),
        "tx-control",
        null);
  }

  private static ChangeEvent deleteEvent(TableId tableId, long id) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.DELETE,
        CaptureOrigin.LOG,
        primaryKey,
        Map.of("id", id),
        null,
        new OpaqueSourcePosition("pos:delete:" + id),
        "tx-delete-" + id,
        null);
  }

  private static LinkedHashMap<String, Object> orderedMap(Object... kvPairs) {
    LinkedHashMap<String, Object> map = new LinkedHashMap<>();
    for (int index = 0; index < kvPairs.length; index += 2) {
      map.put((String) kvPairs[index], kvPairs[index + 1]);
    }
    return map;
  }

  private static Connection mockBatchCapableConnection() throws SQLException {
    Connection connection = mock(Connection.class);
    java.sql.DatabaseMetaData metaData = mock(java.sql.DatabaseMetaData.class);
    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.supportsBatchUpdates()).thenReturn(true);
    return connection;
  }
}
