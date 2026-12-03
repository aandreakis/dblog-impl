package io.github.aandreakis.dblog.sink.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.reconcile.HeartbeatMetadata;
import io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.sink.jdbc.JdbcTypedChangeEventSink.EventSummary;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JdbcTypedChangeEventSinkTests {
  @TempDir Path tempDir;

  private static final TableId WIDGETS = new TableId("appdb", "public", "widgets");
  private static final TableId PAYMENTS = new TableId("appdb", "public", "payments");

  @Test
  void mirrorsInsertedRowsToTargetTablePerSourceSchema() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-insert"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema()));

      sink.appendEvents(List.of(insertWidget(1L, "alpha", true)));

      assertThat(sink.countRows(WIDGETS)).isEqualTo(1L);
      Map<String, Object> row = sink.loadCurrentRow(WIDGETS, primaryKey("id", 1L)).orElseThrow();
      assertThat(row).containsEntry("name", "alpha").containsEntry("enabled", true);
    }
  }

  @Test
  void upsertsLatestStateOnUpdateAndRemovesRowOnDelete() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-upsert"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema()));

      sink.appendEvents(List.of(insertWidget(7L, "before", false)));
      sink.appendEvents(List.of(updateWidget(7L, "after", true)));

      Map<String, Object> updated = sink.loadCurrentRow(WIDGETS, primaryKey("id", 7L)).orElseThrow();
      assertThat(updated).containsEntry("name", "after").containsEntry("enabled", true);

      sink.appendEvents(List.of(deleteWidget(7L)));
      assertThat(sink.loadCurrentRow(WIDGETS, primaryKey("id", 7L))).isEmpty();
      assertThat(sink.countRows(WIDGETS)).isZero();
    }
  }

  @Test
  void filtersWatermarkAndHeartbeatEventsFromMirrorAndCounters() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-filter"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema()));

      sink.appendEvents(
          List.of(
              watermarkControlEvent(),
              heartbeatControlEvent(),
              insertWidget(11L, "kept", true)));

      assertThat(sink.countRows(WIDGETS)).isEqualTo(1L);
      EventSummary summary = sink.summarizeEvents();
      assertThat(summary.totalEvents()).isEqualTo(1L);
      assertThat(summary.logEvents()).isEqualTo(1L);
      assertThat(summary.selectEvents()).isZero();
    }
  }

  @Test
  void summarizesEventsByCaptureOriginAcrossMultipleAppendCalls() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-summary"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema(), paymentsSchema()));

      sink.appendEvents(
          List.of(
              selectOriginRefreshWidget(1L, "from-select"),
              insertWidget(2L, "from-log", true),
              insertPayment(3L, new BigDecimal("9.9900"))));

      EventSummary summary = sink.summarizeEvents();
      assertThat(summary.totalEvents()).isEqualTo(3L);
      assertThat(summary.logEvents()).isEqualTo(2L);
      assertThat(summary.selectEvents()).isEqualTo(1L);

      assertThat(sink.countRows(WIDGETS)).isEqualTo(2L);
      assertThat(sink.countRows(PAYMENTS)).isEqualTo(1L);
    }
  }

  @Test
  void loadFirstNonNullAfterValueReturnsValueFromMirrorTable() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-firstvalue"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema(), paymentsSchema()));
      sink.appendEvents(
          List.of(insertWidget(5L, "alpha", true), insertPayment(6L, new BigDecimal("12.3500"))));

      assertThat(sink.loadFirstNonNullAfterValue(WIDGETS, "name")).contains("alpha");
      assertThat(sink.loadFirstNonNullAfterValue(PAYMENTS, "amount"))
          .contains(new BigDecimal("12.3500"));
      assertThat(sink.loadFirstNonNullAfterValue(PAYMENTS, "missing_column")).isEmpty();
    }
  }

  @Test
  void deleteThenReinsertOfOneKeyInOneBatchKeepsTheReinsertedRow() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-delete-reinsert"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema()));
      sink.appendEvents(List.of(insertWidget(4L, "first", false)));

      // One batch in log order: the row is deleted and then inserted again.
      sink.appendEvents(List.of(deleteWidget(4L), insertWidget(4L, "second", true)));

      Map<String, Object> row = sink.loadCurrentRow(WIDGETS, primaryKey("id", 4L)).orElseThrow();
      assertThat(row).containsEntry("name", "second").containsEntry("enabled", true);
      assertThat(sink.countRows(WIDGETS)).isEqualTo(1L);
    }
  }

  @Test
  void appliesOneBatchInEventOrderAcrossAlternatingUpsertsAndDeletes() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-batch-order"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema()));

      sink.appendEvents(
          List.of(
              // Key 1 ends present with its last state.
              insertWidget(1L, "a", false),
              deleteWidget(1L),
              insertWidget(1L, "b", false),
              updateWidget(1L, "c", true),
              // Key 2 ends absent.
              insertWidget(2L, "x", true),
              deleteWidget(2L),
              // Key 3 was never present, is deleted and then inserted.
              deleteWidget(3L),
              insertWidget(3L, "y", true)));

      Map<String, Object> first = sink.loadCurrentRow(WIDGETS, primaryKey("id", 1L)).orElseThrow();
      assertThat(first).containsEntry("name", "c").containsEntry("enabled", true);
      assertThat(sink.loadCurrentRow(WIDGETS, primaryKey("id", 2L))).isEmpty();
      Map<String, Object> third = sink.loadCurrentRow(WIDGETS, primaryKey("id", 3L)).orElseThrow();
      assertThat(third).containsEntry("name", "y");
      assertThat(sink.countRows(WIDGETS)).isEqualTo(2L);
      EventSummary summary = sink.summarizeEvents();
      assertThat(summary.totalEvents()).isEqualTo(8L);
      assertThat(summary.logEvents()).isEqualTo(8L);
    }
  }

  @Test
  void keepsEventOrderPerTableWhenOneBatchInterleavesTwoTables() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-batch-order-tables"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema(), paymentsSchema()));

      sink.appendEvents(
          List.of(
              insertWidget(1L, "first", false),
              insertPayment(9L, new BigDecimal("1.0000")),
              deleteWidget(1L),
              deletePayment(9L),
              insertWidget(1L, "again", true),
              insertPayment(9L, new BigDecimal("2.5000")),
              insertPayment(10L, new BigDecimal("7.0000")),
              deletePayment(10L)));

      Map<String, Object> widget = sink.loadCurrentRow(WIDGETS, primaryKey("id", 1L)).orElseThrow();
      assertThat(widget).containsEntry("name", "again").containsEntry("enabled", true);
      Map<String, Object> payment =
          sink.loadCurrentRow(PAYMENTS, primaryKey("id", 9L)).orElseThrow();
      assertThat(payment).containsEntry("amount", new BigDecimal("2.5000"));
      assertThat(sink.loadCurrentRow(PAYMENTS, primaryKey("id", 10L))).isEmpty();
      assertThat(sink.countRows(WIDGETS)).isEqualTo(1L);
      assertThat(sink.countRows(PAYMENTS)).isEqualTo(1L);
    }
  }

  @Test
  void appliesSelectOriginRefreshRowsInEventOrderWithDeletes() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-batch-order-select"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema()));
      sink.appendEvents(List.of(insertWidget(5L, "old", false), insertWidget(6L, "old", false)));

      sink.appendEvents(
          List.of(
              deleteWidget(5L),
              selectOriginRefreshWidget(5L, "refreshed"),
              selectOriginRefreshWidget(6L, "refreshed"),
              deleteWidget(6L)));

      Map<String, Object> row = sink.loadCurrentRow(WIDGETS, primaryKey("id", 5L)).orElseThrow();
      assertThat(row).containsEntry("name", "refreshed");
      assertThat(sink.loadCurrentRow(WIDGETS, primaryKey("id", 6L))).isEmpty();
      assertThat(sink.countRows(WIDGETS)).isEqualTo(1L);
    }
  }

  @Test
  void aFailingStatementRollsBackTheBatchesAlreadyExecutedInTheSameCall() {
    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-batch-rollback"))) {
      sink.validateCapturedSchemas(List.of(widgetsSchema()));
      sink.appendEvents(
          List.of(insertWidget(1L, "kept", true), insertWidget(2L, "also kept", true)));

      // The delete of key 1 is executed when the batch switches to the upsert of key 3. That
      // upsert fails when the batch switches again, and the whole call must be undone.
      assertThatThrownBy(
              () ->
                  sink.appendEvents(
                      List.of(deleteWidget(1L), insertWidgetWithInvalidFlag(3L), deleteWidget(2L))))
          .isInstanceOf(RuntimeException.class);

      assertThat(sink.loadCurrentRow(WIDGETS, primaryKey("id", 1L))).isPresent();
      assertThat(sink.loadCurrentRow(WIDGETS, primaryKey("id", 2L))).isPresent();
      assertThat(sink.loadCurrentRow(WIDGETS, primaryKey("id", 3L))).isEmpty();
      assertThat(sink.countRows(WIDGETS)).isEqualTo(2L);
      EventSummary summary = sink.summarizeEvents();
      assertThat(summary.totalEvents()).isEqualTo(2L);
      assertThat(summary.logEvents()).isEqualTo(2L);
      assertThat(summary.selectEvents()).isZero();
    }
  }

  @Test
  void h2SinkConfiguresWriteDelayZeroForCrashDurability() throws Exception {
    Path dbPath = tempDir.resolve("typed-write-delay-zero");
    String jdbcUrl = JdbcTypedChangeEventSink.h2JdbcUrl(dbPath);
    assertThat(jdbcUrl).contains("WRITE_DELAY=0");

    try (JdbcTypedChangeEventSink sink = JdbcTypedChangeEventSink.forH2(dbPath)) {
      sink.validateCapturedSchemas(List.of(widgetsSchema()));
    }
    try (Connection connection = DriverManager.getConnection(jdbcUrl);
        PreparedStatement statement =
            connection.prepareStatement(
                "SELECT SETTING_VALUE FROM INFORMATION_SCHEMA.SETTINGS WHERE SETTING_NAME = 'WRITE_DELAY'");
        ResultSet resultSet = statement.executeQuery()) {
      assertThat(resultSet.next()).isTrue();
      assertThat(resultSet.getString(1)).isEqualTo("0");
    }
  }

  @Test
  void keepsDistinctMirrorTablesForCaseAndSeparatorCollisionVariants() {
    TableId upperUsers = new TableId("appdb", "public", "Users");
    TableId lowerUsers = new TableId("appdb", "public", "users");
    TableId underscoreLeft = new TableId("appdb", "a_b", "c");
    TableId underscoreRight = new TableId("appdb", "a", "b_c");
    TableId hyphenTable = new TableId("appdb", "public", "a-b");
    TableId underscoreTable = new TableId("appdb", "public", "a_b");

    TableSchema upperUsersSchema =
        TableSchema.create(
            upperUsers,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("upper_only", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));
    TableSchema lowerUsersSchema =
        TableSchema.create(
            lowerUsers,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("lower_only", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));
    TableSchema leftSchema =
        TableSchema.create(
            underscoreLeft,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("tag", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));
    TableSchema rightSchema =
        TableSchema.create(
            underscoreRight,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("tag", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));
    TableSchema hyphenSchema =
        TableSchema.create(
            hyphenTable,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("tag", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));
    TableSchema underscoreSchema =
        TableSchema.create(
            underscoreTable,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("tag", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));

    try (JdbcTypedChangeEventSink sink =
        JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-mirror-no-collisions"))) {
      sink.validateCapturedSchemas(
          List.of(
              upperUsersSchema,
              lowerUsersSchema,
              leftSchema,
              rightSchema,
              hyphenSchema,
              underscoreSchema));

      sink.appendEvents(
          List.of(
              insertRow(upperUsers, Map.of("id", 1L), Map.of("id", 1L, "upper_only", "U")),
              insertRow(lowerUsers, Map.of("id", 1L), Map.of("id", 1L, "lower_only", "L")),
              insertRow(underscoreLeft, Map.of("id", 1L), Map.of("id", 1L, "tag", "a_b.c")),
              insertRow(underscoreRight, Map.of("id", 1L), Map.of("id", 1L, "tag", "a.b_c")),
              insertRow(hyphenTable, Map.of("id", 1L), Map.of("id", 1L, "tag", "a-b")),
              insertRow(underscoreTable, Map.of("id", 1L), Map.of("id", 1L, "tag", "a_b"))));

      assertThat(sink.loadCurrentRow(upperUsers, primaryKey("id", 1L)).orElseThrow())
          .containsEntry("upper_only", "U");
      assertThat(sink.loadCurrentRow(lowerUsers, primaryKey("id", 1L)).orElseThrow())
          .containsEntry("lower_only", "L");
      assertThat(sink.loadCurrentRow(underscoreLeft, primaryKey("id", 1L)).orElseThrow())
          .containsEntry("tag", "a_b.c");
      assertThat(sink.loadCurrentRow(underscoreRight, primaryKey("id", 1L)).orElseThrow())
          .containsEntry("tag", "a.b_c");
      assertThat(sink.loadCurrentRow(hyphenTable, primaryKey("id", 1L)).orElseThrow())
          .containsEntry("tag", "a-b");
      assertThat(sink.loadCurrentRow(underscoreTable, primaryKey("id", 1L)).orElseThrow())
          .containsEntry("tag", "a_b");
    }
  }

  @Test
  void mixedCaseColumnsBindNullUsingActualNeutralSqlTypesInsteadOfVarchar() {
    TableId mixedTable = new TableId("appdb", "public", "MixedCaseOrders");
    TableSchema mixedSchema =
        TableSchema.create(
            mixedTable,
            List.of(
                new ColumnDefinition("OrderId", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("PayloadBytes", "bytea", NeutralColumnType.BINARY, false, true),
                new ColumnDefinition("OrderTotal", "decimal(12,2)", NeutralColumnType.DECIMAL, false, true),
                new ColumnDefinition("IsActive", "boolean", NeutralColumnType.BOOLEAN, false, true),
                new ColumnDefinition("CreatedAt", "timestamp", NeutralColumnType.TIMESTAMP, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));

    String jdbcUrl = JdbcTypedChangeEventSink.h2JdbcUrl(tempDir.resolve("typed-mixed-case-nulls"));
    List<Map.Entry<Integer, Integer>> recordedSetNullCalls = new ArrayList<>();
    JdbcTypedChangeEventSink.SqlConnectionSource spyingSource =
        () -> wrapConnectionRecordingSetNull(DriverManager.getConnection(jdbcUrl), recordedSetNullCalls);

    try (JdbcTypedChangeEventSink sink =
        new JdbcTypedChangeEventSink("org.h2.Driver", jdbcUrl, spyingSource)) {
      sink.validateCapturedSchemas(List.of(mixedSchema));

      LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
      afterRow.put("OrderId", 42L);
      afterRow.put("PayloadBytes", null);
      afterRow.put("OrderTotal", null);
      afterRow.put("IsActive", null);
      afterRow.put("CreatedAt", null);
      sink.appendEvents(List.of(insertRow(mixedTable, Map.of("OrderId", 42L), afterRow)));

      assertThat(recordedSetNullCalls)
          .containsExactly(
              Map.entry(2, Types.VARBINARY),
              Map.entry(3, Types.DECIMAL),
              Map.entry(4, Types.BOOLEAN),
              Map.entry(5, Types.TIMESTAMP));
      Map<String, Object> stored =
          sink.loadCurrentRow(mixedTable, primaryKey("OrderId", 42L)).orElseThrow();
      assertThat(stored).containsEntry("OrderId", 42L);
      assertThat(stored.get("PayloadBytes")).isNull();
      assertThat(stored.get("OrderTotal")).isNull();
      assertThat(stored.get("IsActive")).isNull();
      assertThat(stored.get("CreatedAt")).isNull();
    }
  }

  @Test
  void widensMySqlBigIntUnsignedColumnsToDecimal20AndMirrorsMaxUnsigned64BitValues()
      throws Exception {
    TableId unsignedTable = new TableId("mysqlsrc", "appdb", "unsigned_counters");
    TableSchema unsignedSchema =
        TableSchema.create(
            unsignedTable,
            List.of(
                new ColumnDefinition("id", "bigint unsigned", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition(
                    "total_count", "bigint(20) unsigned", NeutralColumnType.INTEGER, false, true),
                new ColumnDefinition(
                    "zerofill_count",
                    "bigint unsigned zerofill",
                    NeutralColumnType.INTEGER,
                    false,
                    true),
                new ColumnDefinition("signed_count", "bigint", NeutralColumnType.INTEGER, false, true),
                new ColumnDefinition(
                    "int_unsigned", "int unsigned", NeutralColumnType.INTEGER, false, true)),
            Instant.parse("2026-04-10T00:00:00Z"));

    BigInteger maxUnsigned64 = new BigInteger("18446744073709551615");
    BigInteger aboveSignedMax = new BigInteger("9223372036854775808");
    BigInteger lowId = BigInteger.valueOf(7L);

    String jdbcUrl = JdbcTypedChangeEventSink.h2JdbcUrl(tempDir.resolve("typed-bigint-unsigned"));
    List<Map.Entry<Integer, Integer>> recordedSetNullCalls = new ArrayList<>();
    JdbcTypedChangeEventSink.SqlConnectionSource spyingSource =
        () -> wrapConnectionRecordingSetNull(DriverManager.getConnection(jdbcUrl), recordedSetNullCalls);

    try (JdbcTypedChangeEventSink sink =
        new JdbcTypedChangeEventSink("org.h2.Driver", jdbcUrl, spyingSource)) {
      sink.validateCapturedSchemas(List.of(unsignedSchema));

      LinkedHashMap<String, Object> maxRow = new LinkedHashMap<>();
      maxRow.put("id", maxUnsigned64);
      maxRow.put("total_count", maxUnsigned64);
      maxRow.put("zerofill_count", aboveSignedMax);
      maxRow.put("signed_count", Long.MAX_VALUE);
      maxRow.put("int_unsigned", 4_294_967_295L);

      LinkedHashMap<String, Object> nullRow = new LinkedHashMap<>();
      nullRow.put("id", lowId);
      nullRow.put("total_count", null);
      nullRow.put("zerofill_count", null);
      nullRow.put("signed_count", null);
      nullRow.put("int_unsigned", null);

      sink.appendEvents(
          List.of(
              insertRow(unsignedTable, Map.of("id", maxUnsigned64), maxRow),
              insertRow(unsignedTable, Map.of("id", lowId), nullRow)));

      assertThat(recordedSetNullCalls)
          .containsExactly(
              Map.entry(2, Types.DECIMAL),
              Map.entry(3, Types.DECIMAL),
              Map.entry(4, Types.BIGINT),
              Map.entry(5, Types.BIGINT));

      Map<String, Object> storedMax =
          sink.loadCurrentRow(unsignedTable, primaryKey("id", maxUnsigned64)).orElseThrow();
      assertThat(storedMax)
          .containsEntry("id", new BigDecimal(maxUnsigned64))
          .containsEntry("total_count", new BigDecimal(maxUnsigned64))
          .containsEntry("zerofill_count", new BigDecimal(aboveSignedMax))
          .containsEntry("signed_count", Long.MAX_VALUE)
          .containsEntry("int_unsigned", 4_294_967_295L);

      assertThat(sink.loadFirstNonNullAfterValue(unsignedTable, "total_count"))
          .contains(new BigDecimal(maxUnsigned64));

      LinkedHashMap<String, Object> updatedMaxRow = new LinkedHashMap<>(maxRow);
      updatedMaxRow.put("total_count", new BigDecimal(aboveSignedMax));
      sink.appendEvents(
          List.of(
              ChangeEventTestFixtures.fromRowMaps(
                  unsignedTable,
                  OperationType.UPDATE,
                  CaptureOrigin.LOG,
                  new LinkedHashMap<>(Map.of("id", maxUnsigned64)),
                  maxRow,
                  updatedMaxRow,
                  new OpaqueSourcePosition("unsigned:update"),
                  "tx-u1",
                  null)));
      assertThat(
              sink.loadCurrentRow(unsignedTable, primaryKey("id", maxUnsigned64))
                  .orElseThrow()
                  .get("total_count"))
          .isEqualTo(new BigDecimal(aboveSignedMax));

      sink.appendEvents(
          List.of(
              ChangeEventTestFixtures.fromRowMaps(
                  unsignedTable,
                  OperationType.DELETE,
                  CaptureOrigin.LOG,
                  new LinkedHashMap<>(Map.of("id", maxUnsigned64)),
                  updatedMaxRow,
                  null,
                  new OpaqueSourcePosition("unsigned:delete"),
                  "tx-d1",
                  null)));
      assertThat(sink.loadCurrentRow(unsignedTable, primaryKey("id", maxUnsigned64))).isEmpty();
      assertThat(sink.countRows(unsignedTable)).isEqualTo(1L);
    }

    String mirrorTableName = MirrorTableNaming.deriveMirrorTableName(unsignedTable);
    try (Connection connection = DriverManager.getConnection(jdbcUrl);
        PreparedStatement statement =
            connection.prepareStatement(
                "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE "
                    + "FROM INFORMATION_SCHEMA.COLUMNS "
                    + "WHERE TABLE_NAME = ? ORDER BY ORDINAL_POSITION")) {
      statement.setString(1, mirrorTableName);
      try (ResultSet rs = statement.executeQuery()) {
        List<String> actualTypes = new ArrayList<>();
        while (rs.next()) {
          actualTypes.add(
              rs.getString("COLUMN_NAME")
                  + ":"
                  + rs.getString("DATA_TYPE")
                  + "("
                  + rs.getInt("NUMERIC_PRECISION")
                  + ","
                  + rs.getInt("NUMERIC_SCALE")
                  + ")");
        }
        assertThat(actualTypes)
            .containsExactly(
                "id:NUMERIC(20,0)",
                "total_count:NUMERIC(20,0)",
                "zerofill_count:NUMERIC(20,0)",
                "signed_count:BIGINT(64,0)",
                "int_unsigned:BIGINT(64,0)");
      }
    }
  }

  private static Connection wrapConnectionRecordingSetNull(
      Connection delegate, List<Map.Entry<Integer, Integer>> recordedSetNullCalls) {
    return (Connection)
        Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
              Object result = method.invoke(delegate, args);
              if ("prepareStatement".equals(method.getName()) && result instanceof PreparedStatement ps) {
                return Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[] {PreparedStatement.class},
                    (psProxy, psMethod, psArgs) -> {
                      if ("setNull".equals(psMethod.getName()) && psArgs != null && psArgs.length >= 2) {
                        recordedSetNullCalls.add(
                            Map.entry((Integer) psArgs[0], (Integer) psArgs[1]));
                      }
                      return psMethod.invoke(ps, psArgs);
                    });
              }
              return result;
            });
  }

  private static ChangeEvent insertRow(
      TableId tableId, Map<String, Object> primaryKey, Map<String, Object> afterRow) {
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        new LinkedHashMap<>(primaryKey),
        null,
        new LinkedHashMap<>(afterRow),
        new OpaqueSourcePosition(tableId.displayName() + ":insert"),
        "tx-row",
        null);
  }

  @Test
  void closeSurfacesTypedSinkCleanupFailures() throws Exception {
    String jdbcUrl = JdbcTypedChangeEventSink.h2JdbcUrl(tempDir.resolve("typed-close-failure"));

    JdbcTypedChangeEventSink sink =
        new JdbcTypedChangeEventSink(
            "org.h2.Driver",
            jdbcUrl,
            new JdbcTypedChangeEventSink.SqlConnectionSource() {
              @Override
              public Connection open() throws SQLException {
                return DriverManager.getConnection(jdbcUrl);
              }

              @Override
              public void close() {
                throw new RuntimeException("typed close boom");
              }
            });

    assertThatThrownBy(sink::close)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Failed to close typed JDBC sink")
        .hasRootCauseMessage("typed close boom");
  }

  // ---- fixtures ------------------------------------------------------------------------------

  private static TableSchema widgetsSchema() {
    return TableSchema.create(
        WIDGETS,
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true),
            new ColumnDefinition("enabled", "boolean", NeutralColumnType.BOOLEAN, false, true)),
        Instant.parse("2026-04-10T00:00:00Z"));
  }

  private static TableSchema paymentsSchema() {
    return TableSchema.create(
        PAYMENTS,
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("amount", "decimal(18,4)", NeutralColumnType.DECIMAL, false, true)),
        Instant.parse("2026-04-10T00:00:00Z"));
  }

  private static ChangeEvent insertWidget(long id, String name, boolean enabled) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("name", name);
    afterRow.put("enabled", enabled);
    return ChangeEventTestFixtures.fromRowMaps(
        WIDGETS,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("widgets:" + id + ":insert"),
        "tx-" + id,
        null);
  }

  private static ChangeEvent updateWidget(long id, String name, boolean enabled) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> beforeRow = new LinkedHashMap<>();
    beforeRow.put("id", id);
    beforeRow.put("name", "before");
    beforeRow.put("enabled", false);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("name", name);
    afterRow.put("enabled", enabled);
    return ChangeEventTestFixtures.fromRowMaps(
        WIDGETS,
        OperationType.UPDATE,
        CaptureOrigin.LOG,
        primaryKey,
        beforeRow,
        afterRow,
        new OpaqueSourcePosition("widgets:" + id + ":update"),
        "tx-" + id + "-up",
        null);
  }

  private static ChangeEvent deleteWidget(long id) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> beforeRow = new LinkedHashMap<>();
    beforeRow.put("id", id);
    beforeRow.put("name", "after");
    beforeRow.put("enabled", true);
    return ChangeEventTestFixtures.fromRowMaps(
        WIDGETS,
        OperationType.DELETE,
        CaptureOrigin.LOG,
        primaryKey,
        beforeRow,
        null,
        new OpaqueSourcePosition("widgets:" + id + ":delete"),
        "tx-" + id + "-del",
        null);
  }

  private static ChangeEvent selectOriginRefreshWidget(long id, String name) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("name", name);
    afterRow.put("enabled", true);
    return ChangeEventTestFixtures.fromRowMaps(
        WIDGETS,
        OperationType.UPDATE,
        CaptureOrigin.SELECT,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("widgets:" + id + ":select"),
        null,
        "dump-" + id);
  }

  private static ChangeEvent insertPayment(long id, BigDecimal amount) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("amount", amount);
    return ChangeEventTestFixtures.fromRowMaps(
        PAYMENTS,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("payments:" + id + ":insert"),
        "tx-pay-" + id,
        null);
  }

  /** An insert whose {@code enabled} value the BOOLEAN column cannot take. */
  private static ChangeEvent insertWidgetWithInvalidFlag(long id) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("name", "broken");
    afterRow.put("enabled", "not-a-boolean");
    return ChangeEventTestFixtures.fromRowMaps(
        WIDGETS,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("widgets:" + id + ":insert-invalid"),
        "tx-" + id + "-invalid",
        null);
  }

  private static ChangeEvent deletePayment(long id) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    return ChangeEventTestFixtures.fromRowMaps(
        PAYMENTS,
        OperationType.DELETE,
        CaptureOrigin.LOG,
        primaryKey,
        new LinkedHashMap<>(primaryKey),
        null,
        new OpaqueSourcePosition("payments:" + id + ":delete"),
        "tx-pay-" + id + "-del",
        null);
  }

  private static ChangeEvent watermarkControlEvent() {
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put(WatermarkMetadata.RUN_ID_COLUMN, "run-1");
    afterRow.put(WatermarkMetadata.TOKEN_COLUMN, "token-x");
    return ChangeEventTestFixtures.fromRowMaps(
        WatermarkMetadata.tableIdFor("appdb"),
        OperationType.WATERMARK,
        CaptureOrigin.LOG,
        new LinkedHashMap<>(Map.of(WatermarkMetadata.PRIMARY_KEY_COLUMN, 1L)),
        null,
        afterRow,
        new OpaqueSourcePosition("wm:1"),
        "tx-wm",
        null);
  }

  private static ChangeEvent heartbeatControlEvent() {
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put(HeartbeatMetadata.RUN_ID_COLUMN, "run-1");
    afterRow.put(HeartbeatMetadata.SOURCE_STREAM_ID_COLUMN, "stream-1");
    afterRow.put(HeartbeatMetadata.TIMESTAMP_COLUMN, "2026-04-10T00:00:01Z");
    return ChangeEventTestFixtures.fromRowMaps(
        HeartbeatMetadata.tableIdFor("appdb"),
        OperationType.HEARTBEAT,
        CaptureOrigin.LOG,
        new LinkedHashMap<>(Map.of(HeartbeatMetadata.PRIMARY_KEY_COLUMN, 1L)),
        null,
        afterRow,
        new OpaqueSourcePosition("hb:1"),
        "tx-hb",
        null);
  }

  private static ImmutableRowImage primaryKey(String column, Object value) {
    LinkedHashMap<String, Object> map = new LinkedHashMap<>();
    map.put(column, value);
    return ImmutableRowImage.of(map);
  }
}
