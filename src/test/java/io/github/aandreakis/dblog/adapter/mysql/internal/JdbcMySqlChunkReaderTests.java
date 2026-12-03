package io.github.aandreakis.dblog.adapter.mysql.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.SchemaDriftException;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.LocalTime;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class JdbcMySqlChunkReaderTests {
  @Test
  void readsTimeAtMicrosecondPrecision() throws Exception {
    TableSchema schema = timeSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    LocalTime expectedTime = LocalTime.of(10, 15, 30, 123_456_000);

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getObject(2, LocalTime.class)).thenReturn(expectedTime);

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(connection, "job-time", schema, null, null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst()).containsEntry("observed_at", expectedTime);
    verify(resultSet).getObject(2, LocalTime.class);
  }

  @Test
  void readPrimaryKeyTupleNormalizesTinyint1IntegerAndBit1ByteArrayForBooleanPrimaryKeys()
      throws Exception {
    TableSchema tinyintBoolSchema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "flag_items"),
            List.of(
                new ColumnDefinition("active", "tinyint(1)", NeutralColumnType.BOOLEAN, true, false),
                new ColumnDefinition("label", "varchar(64)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-03-21T00:00:00Z"));
    Connection connection1 = configuredConnection();
    PreparedStatement stmt1 = mock(PreparedStatement.class);
    ResultSet rs1 = mock(ResultSet.class);
    when(connection1.prepareStatement(MySqlSql.tableScanUpperBoundPrimaryKeySql(tinyintBoolSchema)))
        .thenReturn(stmt1);
    when(stmt1.executeQuery()).thenReturn(rs1);
    when(rs1.next()).thenReturn(true, false);
    when(rs1.getObject(1)).thenReturn(1);

    assertThat(
            new JdbcMySqlChunkReader()
                .tableScanUpperBoundPrimaryKeyTuple(connection1, tinyintBoolSchema)
                .map(PrimaryKeyTuple::literal))
        .contains("true");

    TableSchema bitBoolSchema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "bit_flag_items"),
            List.of(
                new ColumnDefinition("flag", "bit(1)", NeutralColumnType.BOOLEAN, true, false),
                new ColumnDefinition("label", "varchar(64)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-03-21T00:00:00Z"));
    Connection connection2 = configuredConnection();
    PreparedStatement stmt2 = mock(PreparedStatement.class);
    ResultSet rs2 = mock(ResultSet.class);
    when(connection2.prepareStatement(MySqlSql.tableScanUpperBoundPrimaryKeySql(bitBoolSchema)))
        .thenReturn(stmt2);
    when(stmt2.executeQuery()).thenReturn(rs2);
    when(rs2.next()).thenReturn(true, false);
    when(rs2.getObject(1)).thenReturn(new byte[] {1});

    assertThat(
            new JdbcMySqlChunkReader()
                .tableScanUpperBoundPrimaryKeyTuple(connection2, bitBoolSchema)
                .map(PrimaryKeyTuple::literal))
        .contains("true");
  }

  @Test
  void readsOrderedTableChunkThroughJdbcAndUsesLookaheadForFinalChunk() throws Exception {
    TableSchema schema = schemaWithIgnoredColumn();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, true)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, true, false);
    when(resultSet.getObject(1)).thenReturn(1L, 2L, 3L);
    when(resultSet.getObject(2)).thenReturn("one", "two", "three");

    Optional<Chunk> chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(connection, "job-1", schema, null, schema.primaryKeyTupleFromLiteral("3"), 2);

    assertThat(chunk).isPresent();
    assertThat(chunk.orElseThrow().rows()).hasSize(2);
    assertThat(chunk.orElseThrow().rows().get(0)).containsEntry("id", 1L).containsEntry("name", "one");
    assertThat(chunk.orElseThrow().rows().get(0)).doesNotContainKey("geom");
    assertThat(chunk.orElseThrow().lastPrimaryKey()).isEqualTo("2");
    assertThat(chunk.orElseThrow().finalChunk()).isFalse();

    verify(statement).setObject(1, 3L);
    verify(statement).setInt(2, 3);
  }

  @Test
  void preservesNullableSelectedColumnValuesInChunkRows() throws Exception {
    TableSchema schema = numericSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getObject(2)).thenReturn((Object) null);

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(connection, "job-null", schema, (PrimaryKeyTuple) null, (PrimaryKeyTuple) null, 1)
            .orElseThrow();

    assertThat(chunk.rows()).hasSize(1);
    assertThat(chunk.rows().getFirst()).containsEntry("id", 1L).containsEntry("name", null);
    assertThat(chunk.finalChunk()).isTrue();
  }

  @Test
  void canonicalizesResumeAndUpperBoundBeforeBindingTableChunk() throws Exception {
    TableSchema schema = numericSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, true, true)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getObject(1)).thenReturn(10L, 20L);
    when(resultSet.getObject(2)).thenReturn("ten", "twenty");

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(
                connection,
                "job-2",
                schema,
                schema.primaryKeyTupleFromLiteral("02"),
                schema.primaryKeyTupleFromLiteral("020"),
                2)
            .orElseThrow();

    assertThat(chunk.startAfterPrimaryKey()).isEqualTo("2");
    assertThat(chunk.rows()).extracting(row -> row.get("id")).containsExactly(10L, 20L);
    assertThat(chunk.lastPrimaryKey()).isEqualTo("20");
    assertThat(chunk.finalChunk()).isTrue();

    verify(statement).setObject(1, 2L);
    verify(statement).setObject(2, 20L);
    verify(statement).setInt(3, 3);
  }

  @Test
  void readsTableScanUpperBoundPrimaryKeyThroughJdbc() throws Exception {
    TableSchema schema = numericSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.tableScanUpperBoundPrimaryKeySql(schema)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(20L);

    assertThat(
            new JdbcMySqlChunkReader()
                .tableScanUpperBoundPrimaryKeyTuple(connection, schema)
                .map(PrimaryKeyTuple::literal))
        .contains("20");
  }

  @Test
  void readsTargetedRepairKeysInCanonicalRequestedOrder() throws Exception {
    TableSchema schema = numericSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.targetedPrimaryKeysReadSql(schema, 3)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getObject(1)).thenReturn(10L, 2L);
    when(resultSet.getObject(2)).thenReturn("ten", "two");

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .targetedPrimaryKeyTuples(
                connection, "job-3", schema, schema.primaryKeyTuplesFromLiterals(List.of("02", "2", "10", "99")))
            .orElseThrow();

    assertThat(chunk.rows()).extracting(row -> row.get("id")).containsExactly(2L, 10L);
    assertThat(chunk.lastPrimaryKey()).isEqualTo("10");
    verify(statement).setObject(1, 2L);
    verify(statement).setObject(2, 10L);
    verify(statement).setObject(3, 99L);
  }

  @Test
  void failsClosedWhenTargetedRepairWidensPrimaryKeyDecode() throws Exception {
    TableSchema schema = numericSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.targetedPrimaryKeysReadSql(schema, 1)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn("1a");
    when(resultSet.getObject(2)).thenReturn("coerced-match");

    assertThatThrownBy(
            () ->
                new JdbcMySqlChunkReader()
                    .targetedPrimaryKeyTuples(
                        connection, "job-3-drift", schema, schema.primaryKeyTuplesFromLiterals(List.of("1"))))
        .isInstanceOf(SchemaDriftException.class)
        .hasMessageContaining("neutral type");
  }

  @Test
  void doesNotRequeryEveryStringKeyWhenTheBulkTargetedReadFindsNothing() throws Exception {
    TableSchema schema = stringSchema();
    Connection connection = configuredConnection();
    PreparedStatement bulkStatement = mock(PreparedStatement.class);
    PreparedStatement fallbackStatement = mock(PreparedStatement.class);
    ResultSet bulkResultSet = mock(ResultSet.class);
    ResultSet fallbackResultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.targetedPrimaryKeysReadSql(schema, 2)))
        .thenReturn(bulkStatement);
    when(connection.prepareStatement(MySqlSql.targetedPrimaryKeysReadSql(schema, 1)))
        .thenReturn(fallbackStatement);
    when(bulkStatement.executeQuery()).thenReturn(bulkResultSet);
    when(fallbackStatement.executeQuery()).thenReturn(fallbackResultSet);
    when(bulkResultSet.next()).thenReturn(false);
    when(fallbackResultSet.next()).thenReturn(false);

    assertThat(
            new JdbcMySqlChunkReader()
                .targetedPrimaryKeyTuples(
                    connection,
                    "job-missing-strings",
                    schema,
                    schema.primaryKeyTuplesFromLiterals(List.of("missing-a", "missing-b"))))
        .isEmpty();

    verify(connection, times(1))
        .prepareStatement(org.mockito.ArgumentMatchers.anyString());
  }

  @Test
  void doesNotIssueNPlusOneQueriesWhenStringPrimaryKeyTargetedRepairHasManyMissingKeys()
      throws Exception {
    TableSchema schema = stringSchema();
    try (Connection raw =
            java.sql.DriverManager.getConnection(
                "jdbc:h2:mem:mysql_targeted_nplus1;MODE=MySQL;DATABASE_TO_LOWER=TRUE;IGNORECASE=TRUE;DB_CLOSE_DELAY=-1");
        java.sql.Statement ddl = raw.createStatement()) {
      ddl.execute("CREATE SCHEMA IF NOT EXISTS `appdb`");
      ddl.execute(
          "CREATE TABLE `appdb`.`string_widgets` (`id` VARCHAR(64) PRIMARY KEY, `name` VARCHAR(64))");
      ddl.execute(
          "INSERT INTO `appdb`.`string_widgets` (`id`, `name`) VALUES ('present-0', 'zero'), ('a', 'alpha'), ('b', 'beta')");

      java.util.concurrent.atomic.AtomicInteger prepareCount =
          new java.util.concurrent.atomic.AtomicInteger();
      Connection counting =
          (Connection)
              java.lang.reflect.Proxy.newProxyInstance(
                  Connection.class.getClassLoader(),
                  new Class<?>[] {Connection.class},
                  (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName())) {
                      prepareCount.incrementAndGet();
                    }
                    try {
                      return method.invoke(raw, args);
                    } catch (java.lang.reflect.InvocationTargetException ex) {
                      throw ex.getCause();
                    }
                  });
      JdbcMySqlChunkReader reader = new JdbcMySqlChunkReader();

      // Case 1: 1 present + 100 missing keys -> must NOT issue 101 queries!
      java.util.ArrayList<String> keys1 = new java.util.ArrayList<>();
      keys1.add("present-0");
      for (int i = 1; i <= 100; i++) {
        keys1.add("missing-" + i);
      }
      Chunk chunk1 =
          reader
              .targetedPrimaryKeyTuples(
                  counting, "job-n1", schema, schema.primaryKeyTuplesFromLiterals(keys1))
              .orElseThrow();
      assertThat(chunk1.rows()).extracting(row -> row.get("id")).containsExactly("present-0");
      assertThat(chunk1.matchedRequestedPrimaryKeyTuples())
          .extracting(PrimaryKeyTuple::literal)
          .containsExactly("present-0");
      assertThat(prepareCount.get()).isLessThanOrEqualTo(2);

      // Case 2: single collation-variant key ("A" -> "a") resolves in 1 query total
      prepareCount.set(0);
      Chunk chunk2 =
          reader
              .targetedPrimaryKeyTuples(
                  counting, "job-single-ci", schema, schema.primaryKeyTuplesFromLiterals(List.of("A")))
              .orElseThrow();
      assertThat(chunk2.rows()).extracting(row -> row.get("id")).containsExactly("a");
      assertThat(chunk2.matchedRequestedPrimaryKeyTuples())
          .extracting(PrimaryKeyTuple::literal)
          .containsExactly("A");
      assertThat(prepareCount.get()).isEqualTo(1);

      // Case 3: mix of exact match ("a"), collation variants ("A", "B"), and 50 missing keys
      prepareCount.set(0);
      java.util.ArrayList<String> keys3 = new java.util.ArrayList<>(List.of("a", "A", "B"));
      for (int i = 1; i <= 50; i++) {
        keys3.add("absent-" + i);
      }
      Chunk chunk3 =
          reader
              .targetedPrimaryKeyTuples(
                  counting, "job-mix-ci", schema, schema.primaryKeyTuplesFromLiterals(keys3))
              .orElseThrow();
      assertThat(chunk3.rows()).extracting(row -> row.get("id")).containsExactly("a", "b");
      assertThat(chunk3.matchedRequestedPrimaryKeyTuples())
          .extracting(PrimaryKeyTuple::literal)
          .containsExactly("a", "A", "B");
      assertThat(prepareCount.get()).isLessThanOrEqualTo(2);

      // Case 4: composite string+bigint primary key collation variant + missing keys
      ddl.execute(
          "CREATE TABLE `appdb`.`widgets` (`tenant_id` VARCHAR(64) NOT NULL, `widget_id` BIGINT NOT NULL, `name` VARCHAR(64), PRIMARY KEY (`tenant_id`, `widget_id`))");
      ddl.execute(
          "INSERT INTO `appdb`.`widgets` (`tenant_id`, `widget_id`, `name`) VALUES ('acme', 1, 'first')");
      TableSchema composite = compositeSchema();
      prepareCount.set(0);
      List<PrimaryKeyTuple> compositeKeys =
          List.of(
              composite.primaryKeyTupleFor(java.util.Map.of("tenant_id", "ACME", "widget_id", 1L)),
              composite.primaryKeyTupleFor(
                  java.util.Map.of("tenant_id", "missing-1", "widget_id", 2L)),
              composite.primaryKeyTupleFor(
                  java.util.Map.of("tenant_id", "missing-2", "widget_id", 3L)));
      Chunk chunk4 =
          reader.targetedPrimaryKeyTuples(counting, "job-composite-ci", composite, compositeKeys).orElseThrow();
      assertThat(chunk4.rows()).singleElement().satisfies(row -> {
        assertThat(row.get("tenant_id")).isEqualTo("acme");
        assertThat(row.get("widget_id")).isEqualTo(1L);
      });
      assertThat(chunk4.matchedRequestedPrimaryKeyTuples()).containsExactly(compositeKeys.getFirst());
      assertThat(prepareCount.get()).isLessThanOrEqualTo(2);

      // Case 5: > 200 unmatched keys (250 missing + 2 present, with collation variant "B"
      // positioned in batch 2 after index 200) exercises multi-batch pagination cleanly.
      prepareCount.set(0);
      java.util.ArrayList<String> keys5 = new java.util.ArrayList<>();
      keys5.add("a");
      for (int i = 1; i <= 249; i++) {
        keys5.add("missing-page-" + i);
      }
      keys5.add("B");
      keys5.add("missing-page-250");
      Chunk chunk5 =
          reader
              .targetedPrimaryKeyTuples(
                  counting, "job-multibatch", schema, schema.primaryKeyTuplesFromLiterals(keys5))
              .orElseThrow();
      assertThat(chunk5.rows()).extracting(row -> row.get("id")).containsExactly("a", "b");
      assertThat(chunk5.matchedRequestedPrimaryKeyTuples())
          .extracting(PrimaryKeyTuple::literal)
          .containsExactly("a", "B");
      // 1 bulk IN query + 2 equivalence batches (200 keys + 51 keys)
      assertThat(prepareCount.get()).isEqualTo(3);
    }
  }

  @Test
  void failsWhenSourceEquivalenceMapsOneRequestedKeyToMultipleDistinctRows() throws Exception {
    TableSchema schema = stringSchema();
    Connection connection = configuredConnection();
    PreparedStatement bulkStatement = mock(PreparedStatement.class);
    ResultSet bulkResultSet = mock(ResultSet.class);
    PreparedStatement eqStatement = mock(PreparedStatement.class);
    ResultSet eqResultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.targetedPrimaryKeysReadSql(schema, 2)))
        .thenReturn(bulkStatement);
    when(bulkStatement.executeQuery()).thenReturn(bulkResultSet);
    when(bulkResultSet.next()).thenReturn(true, true, false);
    when(bulkResultSet.getObject(1)).thenReturn("a", "a ");
    when(bulkResultSet.getObject(2)).thenReturn("first", "second");

    when(connection.prepareStatement(MySqlSql.targetedPrimaryKeyEquivalenceSql(schema, 2, 2)))
        .thenReturn(eqStatement);
    when(eqStatement.executeQuery()).thenReturn(eqResultSet);
    when(eqResultSet.next()).thenReturn(true, true, false);
    when(eqResultSet.getObject(1)).thenReturn("a", "a ");
    when(eqResultSet.getInt(2)).thenReturn(1, 1);
    when(eqResultSet.getInt(3)).thenReturn(0, 0);

    JdbcMySqlChunkReader reader = new JdbcMySqlChunkReader();
    assertThatThrownBy(
            () ->
                reader.targetedPrimaryKeyTuples(
                    connection,
                    "job-conflict",
                    schema,
                    schema.primaryKeyTuplesFromLiterals(List.of("A", "X"))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("multiple rows for source-equivalent primary key")
        .hasMessageContaining("A");
  }

  @Test
  void buildsCompositePrimaryKeyChunkQueries() {
    TableSchema schema = compositeSchema();

    assertThat(MySqlSql.tableChunkReadSql(schema, true, true))
        .isEqualTo(
            "SELECT `tenant_id`, `widget_id`, `name` FROM `appdb`.`widgets` WHERE (`tenant_id`, `widget_id`) > (?, ?) AND (`tenant_id`, `widget_id`) <= (?, ?) ORDER BY `tenant_id` ASC, `widget_id` ASC LIMIT ?");
    assertThat(MySqlSql.targetedPrimaryKeysReadSql(schema, 2))
        .isEqualTo(
            "SELECT `tenant_id`, `widget_id`, `name` FROM `appdb`.`widgets` WHERE (`tenant_id`, `widget_id`) IN ((?, ?), (?, ?))");
    assertThat(MySqlSql.tableChunkReadSql(schema, true, true))
        .isSameAs(MySqlSql.tableChunkReadSql(schema, true, true));
    assertThat(MySqlSql.targetedPrimaryKeysReadSql(schema, 2))
        .isSameAs(MySqlSql.targetedPrimaryKeysReadSql(schema, 2));
  }

  @Test
  void paginatesSingleAndCompositeEnumPrimaryKeysWithoutMissingRowsWhenDeclarationOrderDiffersFromLexicalOrder()
      throws Exception {
    TableSchema singleEnumSchema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "enum_items"),
            List.of(
                new ColumnDefinition(
                    "status", "enum('zebra','alpha')", NeutralColumnType.ENUM_STRING, true, false),
                new ColumnDefinition("payload", "varchar(32)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-03-21T00:00:00Z"));
    TableSchema compositeEnumSchema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "composite_enum_items"),
            List.of(
                new ColumnDefinition(
                    "status",
                    "enum('zebra','alpha')",
                    NeutralColumnType.ENUM_STRING,
                    true,
                    1,
                    false),
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, 2, false),
                new ColumnDefinition("payload", "varchar(32)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-03-21T00:00:00Z"));

    assertThat(MySqlSql.tableScanUpperBoundPrimaryKeySql(singleEnumSchema))
        .isEqualTo(
            "SELECT `status` FROM `appdb`.`enum_items` ORDER BY CONCAT(`status`, '') DESC LIMIT 1");
    assertThat(MySqlSql.tableChunkReadSql(singleEnumSchema, true, true))
        .isEqualTo(
            "SELECT `status`, `payload` FROM `appdb`.`enum_items` WHERE CONCAT(`status`, '') > ? AND CONCAT(`status`, '') <= ? ORDER BY CONCAT(`status`, '') ASC LIMIT ?");
    assertThat(MySqlSql.tableScanUpperBoundPrimaryKeySql(compositeEnumSchema))
        .isEqualTo(
            "SELECT `status`, `id` FROM `appdb`.`composite_enum_items` ORDER BY CONCAT(`status`, '') DESC, `id` DESC LIMIT 1");
    assertThat(MySqlSql.tableChunkReadSql(compositeEnumSchema, true, true))
        .isEqualTo(
            "SELECT `status`, `id`, `payload` FROM `appdb`.`composite_enum_items` WHERE (CONCAT(`status`, ''), `id`) > (?, ?) AND (CONCAT(`status`, ''), `id`) <= (?, ?) ORDER BY CONCAT(`status`, '') ASC, `id` ASC LIMIT ?");

    try (Connection conn =
            java.sql.DriverManager.getConnection(
                "jdbc:h2:mem:mysql_enum_keyset;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
        java.sql.Statement ddl = conn.createStatement()) {
      ddl.execute("CREATE SCHEMA IF NOT EXISTS `appdb`");
      ddl.execute(
          "CREATE TABLE `appdb`.`enum_items` (`status` ENUM('zebra', 'alpha') PRIMARY KEY, `payload` VARCHAR(32))");
      ddl.execute(
          "INSERT INTO `appdb`.`enum_items` (`status`, `payload`) VALUES ('zebra', 'z'), ('alpha', 'a')");

      JdbcMySqlChunkReader reader = new JdbcMySqlChunkReader();
      PrimaryKeyTuple singleUpperBound =
          reader.tableScanUpperBoundPrimaryKeyTuple(conn, singleEnumSchema).orElseThrow();
      assertThat(singleUpperBound.literal()).isEqualTo("zebra");

      Chunk chunk1 =
          reader
              .nextTableChunk(conn, "job-enum-1", singleEnumSchema, null, singleUpperBound, 1)
              .orElseThrow();
      assertThat(chunk1.rows()).extracting(row -> row.get("status")).containsExactly("alpha");
      assertThat(chunk1.finalChunk()).isFalse();

      Chunk chunk2 =
          reader
              .nextTableChunk(
                  conn, "job-enum-1", singleEnumSchema, chunk1.lastPrimaryKeyTuple(), singleUpperBound, 1)
              .orElseThrow();
      assertThat(chunk2.rows()).extracting(row -> row.get("status")).containsExactly("zebra");
      assertThat(chunk2.finalChunk()).isTrue();

      ddl.execute(
          "CREATE TABLE `appdb`.`composite_enum_items` (`status` ENUM('zebra', 'alpha') NOT NULL, `id` BIGINT NOT NULL, `payload` VARCHAR(32), PRIMARY KEY (`status`, `id`))");
      ddl.execute(
          "INSERT INTO `appdb`.`composite_enum_items` (`status`, `id`, `payload`) VALUES ('zebra', 1, 'z1'), ('zebra', 2, 'z2'), ('alpha', 1, 'a1'), ('alpha', 2, 'a2')");

      PrimaryKeyTuple compositeUpperBound =
          reader.tableScanUpperBoundPrimaryKeyTuple(conn, compositeEnumSchema).orElseThrow();
      assertThat(compositeUpperBound.values().get(0).normalizedValue()).isEqualTo("zebra");
      assertThat(compositeUpperBound.values().get(1).normalizedValue())
          .isEqualTo(java.math.BigInteger.valueOf(2));

      Chunk compChunk1 =
          reader
              .nextTableChunk(conn, "job-enum-2", compositeEnumSchema, null, compositeUpperBound, 2)
              .orElseThrow();
      assertThat(compChunk1.rows())
          .extracting(row -> row.get("status") + ":" + row.get("id"))
          .containsExactly("alpha:1", "alpha:2");
      assertThat(compChunk1.finalChunk()).isFalse();

      Chunk compChunk2 =
          reader
              .nextTableChunk(
                  conn,
                  "job-enum-2",
                  compositeEnumSchema,
                  compChunk1.lastPrimaryKeyTuple(),
                  compositeUpperBound,
                  2)
              .orElseThrow();
      assertThat(compChunk2.rows())
          .extracting(row -> row.get("status") + ":" + row.get("id"))
          .containsExactly("zebra:1", "zebra:2");
      assertThat(compChunk2.finalChunk()).isTrue();
    }
  }

  @Test
  void readsMysqlTimestampColumnsAsUtcInstantsToAlignWithBinlogPath() throws Exception {
    // MySQL TIMESTAMP is UTC-stored but session-TZ-displayed. The binlog decoder always
    // emits UTC Instants; the chunk reader must match by pinning the TIMESTAMP read to
    // UTC via a UTC Calendar rather than letting bare getObject return a session-local
    // LocalDateTime. Without this alignment the apply sink sees two different
    // representations for the same row within the same watermark window and Postgres
    // TIMESTAMPTZ drifts by the client JVM's default offset.
    TableSchema schema = timestampSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    Instant capturedInstant = Instant.parse("2026-04-17T00:53:21Z");

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getTimestamp(org.mockito.ArgumentMatchers.eq(2), utcCalendarMatcher()))
        .thenReturn(java.sql.Timestamp.from(capturedInstant));

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(connection, "job-ts", schema, (PrimaryKeyTuple) null, (PrimaryKeyTuple) null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst()).containsEntry("updated_at", capturedInstant);
    // The naked getObject path must NOT be used for TIMESTAMP columns. This guards against
    // a regression where the type-aware branch is removed and LocalDateTime leaks back in.
    org.mockito.Mockito.verify(resultSet, org.mockito.Mockito.never()).getObject(2);
    org.mockito.Mockito.verify(resultSet).getTimestamp(org.mockito.ArgumentMatchers.eq(2), utcCalendarMatcher());
  }

  @Test
  void readsMysqlDatetimeColumnsThroughTheZoneLessPath() throws Exception {
    // DATETIME is zone-less; read it via typed LocalDateTime so JDBC drivers return a
    // wall-clock LocalDateTime without JVM zone conversion. Only TIMESTAMP uses the
    // UTC-Calendar Instant path.
    TableSchema schema = datetimeSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    java.time.LocalDateTime wallClock = java.time.LocalDateTime.parse("2026-04-17T08:53:21");

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getObject(2, java.time.LocalDateTime.class)).thenReturn(wallClock);

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(connection, "job-dt", schema, (PrimaryKeyTuple) null, (PrimaryKeyTuple) null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst()).containsEntry("occurred_at", wallClock);
    org.mockito.Mockito.verify(resultSet).getObject(2, java.time.LocalDateTime.class);
    org.mockito.Mockito.verify(resultSet, org.mockito.Mockito.never())
        .getTimestamp(org.mockito.ArgumentMatchers.eq(2), utcCalendarMatcher());
  }

  @Test
  void readsMysqlDatetimeViaTypedLocalDateTimeEvenWhenUntypedGetObjectReturnsSqlTimestamp()
      throws Exception {
    java.util.TimeZone originalDefault = java.util.TimeZone.getDefault();
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Tokyo"));
    try {
      TableSchema schema = datetimeSchema();
      Connection connection = configuredConnection();
      PreparedStatement statement = mock(PreparedStatement.class);
      ResultSet resultSet = mock(ResultSet.class);
      java.time.LocalDateTime wallClock = java.time.LocalDateTime.parse("2026-04-17T08:53:21");

      when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
          .thenReturn(statement);
      when(statement.executeQuery()).thenReturn(resultSet);
      when(resultSet.next()).thenReturn(true, false);
      when(resultSet.getObject(1)).thenReturn(1L);
      when(resultSet.getObject(2)).thenReturn(java.sql.Timestamp.valueOf(wallClock));
      when(resultSet.getObject(2, java.time.LocalDateTime.class)).thenReturn(wallClock);

      Chunk chunk =
          new JdbcMySqlChunkReader()
              .nextTableChunk(
                  connection, "job-dt-typed", schema, (PrimaryKeyTuple) null, (PrimaryKeyTuple) null, 1)
              .orElseThrow();

      assertThat(chunk.rows().getFirst()).containsEntry("occurred_at", wallClock);
      verify(resultSet).getObject(2, java.time.LocalDateTime.class);
    } finally {
      java.util.TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void bindsMysqlDatetimePrimaryKeyDirectlyAsLocalDateTimeAcrossDstGap() throws Exception {
    java.util.TimeZone originalDefault = java.util.TimeZone.getDefault();
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/Los_Angeles"));
    try {
      TableSchema schema = datetimePrimaryKeySchema();
      Connection connection = configuredConnection();
      PreparedStatement statement = mock(PreparedStatement.class);
      ResultSet resultSet = mock(ResultSet.class);
      // 2026-03-08 02:30 does not exist in America/Los_Angeles (spring-forward DST gap);
      // Timestamp.valueOf(...) silently shifts it to 03:30:00.
      java.time.LocalDateTime dstGapWallClock = java.time.LocalDateTime.parse("2026-03-08T02:30:00");
      java.time.LocalDateTime stopAtWallClock = java.time.LocalDateTime.parse("2026-03-08T04:00:00");
      java.time.LocalDateTime rowWallClock = java.time.LocalDateTime.parse("2026-03-08T03:15:00");

      when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, true, true)))
          .thenReturn(statement);
      when(statement.executeQuery()).thenReturn(resultSet);
      when(resultSet.next()).thenReturn(true, false);
      when(resultSet.getObject(1, java.time.LocalDateTime.class)).thenReturn(rowWallClock);
      when(resultSet.getObject(2)).thenReturn("payload");

      Chunk chunk =
          new JdbcMySqlChunkReader()
              .nextTableChunk(
                  connection,
                  "job-dt-dst",
                  schema,
                  schema.primaryKeyTupleFromLiteral("2026-03-08T02:30:00"),
                  schema.primaryKeyTupleFromLiteral("2026-03-08T04:00:00"),
                  1)
              .orElseThrow();

      assertThat(chunk.rows().getFirst()).containsEntry("occurred_at", rowWallClock);
      verify(statement).setObject(1, dstGapWallClock);
      verify(statement).setObject(2, stopAtWallClock);
      verify(statement).setInt(3, 2);
    } finally {
      java.util.TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void bindsMysqlTimestampPrimaryKeyWithExplicitUtcCalendarForChunkBounds() throws Exception {
    java.util.TimeZone originalDefault = java.util.TimeZone.getDefault();
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Tokyo"));
    try {
      TableSchema schema = timestampPrimaryKeySchema();
      Connection connection = configuredConnection();
      PreparedStatement statement = mock(PreparedStatement.class);
      ResultSet resultSet = mock(ResultSet.class);
      Instant startInstant = Instant.parse("2026-04-17T00:00:00Z");
      Instant stopInstant = Instant.parse("2026-04-17T02:00:00Z");
      Instant rowInstant = Instant.parse("2026-04-17T01:00:00Z");

      when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, true, true)))
          .thenReturn(statement);
      when(statement.executeQuery()).thenReturn(resultSet);
      when(resultSet.next()).thenReturn(true, false);
      when(resultSet.getTimestamp(org.mockito.ArgumentMatchers.eq(1), utcCalendarMatcher()))
          .thenReturn(java.sql.Timestamp.from(rowInstant));
      when(resultSet.getObject(2)).thenReturn("payload");

      Chunk chunk =
          new JdbcMySqlChunkReader()
              .nextTableChunk(
                  connection,
                  "job-ts-pk",
                  schema,
                  schema.primaryKeyTupleFromLiteral("2026-04-17T00:00:00Z"),
                  schema.primaryKeyTupleFromLiteral("2026-04-17T02:00:00Z"),
                  1)
              .orElseThrow();

      assertThat(chunk.rows().getFirst()).containsEntry("updated_at", rowInstant);
      verify(statement)
          .setTimestamp(
              org.mockito.ArgumentMatchers.eq(1),
              org.mockito.ArgumentMatchers.eq(java.sql.Timestamp.from(startInstant)),
              utcCalendarMatcher());
      verify(statement)
          .setTimestamp(
              org.mockito.ArgumentMatchers.eq(2),
              org.mockito.ArgumentMatchers.eq(java.sql.Timestamp.from(stopInstant)),
              utcCalendarMatcher());
      verify(statement, org.mockito.Mockito.never())
          .setObject(org.mockito.ArgumentMatchers.eq(1), org.mockito.ArgumentMatchers.any());
      verify(statement, org.mockito.Mockito.never())
          .setObject(org.mockito.ArgumentMatchers.eq(2), org.mockito.ArgumentMatchers.any());
      verify(statement).setInt(3, 2);
    } finally {
      java.util.TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void bindsMysqlTimestampAndDatetimeCompositePrimaryKeyWithMatchingJdbcBindingModes()
      throws Exception {
    java.util.TimeZone originalDefault = java.util.TimeZone.getDefault();
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/Los_Angeles"));
    try {
      TableSchema schema = timestampAndDatetimeCompositePrimaryKeySchema();
      Connection connection = configuredConnection();
      PreparedStatement statement = mock(PreparedStatement.class);
      ResultSet resultSet = mock(ResultSet.class);
      Instant tsInstant = Instant.parse("2026-03-08T10:30:00Z");
      java.time.LocalDateTime dtWallClock = java.time.LocalDateTime.parse("2026-03-08T02:30:00");

      when(connection.prepareStatement(MySqlSql.targetedPrimaryKeysReadSql(schema, 1)))
          .thenReturn(statement);
      when(statement.executeQuery()).thenReturn(resultSet);
      when(resultSet.next()).thenReturn(true, false);
      when(resultSet.getTimestamp(org.mockito.ArgumentMatchers.eq(1), utcCalendarMatcher()))
          .thenReturn(java.sql.Timestamp.from(tsInstant));
      when(resultSet.getObject(2, java.time.LocalDateTime.class)).thenReturn(dtWallClock);
      when(resultSet.getObject(3)).thenReturn("mixed");

      Chunk chunk =
          new JdbcMySqlChunkReader()
              .targetedPrimaryKeyTuples(
                  connection,
                  "job-ts-dt-targeted",
                  schema,
                  schema.primaryKeyTuplesFromLiterals(
                      List.of("{updated_at=2026-03-08T10:30:00Z,occurred_at=2026-03-08T02:30:00}")))
              .orElseThrow();

      assertThat(chunk.rows().getFirst())
          .containsEntry("updated_at", tsInstant)
          .containsEntry("occurred_at", dtWallClock);
      verify(statement)
          .setTimestamp(
              org.mockito.ArgumentMatchers.eq(1),
              org.mockito.ArgumentMatchers.eq(java.sql.Timestamp.from(tsInstant)),
              utcCalendarMatcher());
      verify(statement).setObject(2, dtWallClock);
    } finally {
      java.util.TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void leavesNonTemporalColumnsOnTheGenericGetObjectPath() throws Exception {
    // Regression guard: only TIMESTAMP columns route through the UTC-Calendar branch.
    // Any other column (here BIGINT, VARCHAR) must keep using bare getObject so the
    // existing Connector/J type handling is preserved.
    TableSchema schema = numericSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(42L);
    when(resultSet.getObject(2)).thenReturn("alice");

    new JdbcMySqlChunkReader()
        .nextTableChunk(connection, "job-plain", schema, (PrimaryKeyTuple) null, (PrimaryKeyTuple) null, 1)
        .orElseThrow();

    org.mockito.Mockito.verify(resultSet, org.mockito.Mockito.never())
        .getTimestamp(org.mockito.ArgumentMatchers.anyInt(), utcCalendarMatcher());
  }

  @Test
  void readsMysqlYearColumnsAsPlainIntegers() throws Exception {
    // MySQL YEAR maps to neutral INTEGER, but Connector/J returns YEAR columns as
    // java.sql.Date with the default yearIsDateType=true setting. The normalizer's
    // INTEGER path then tries to parse "2026-01-01" as a BigInteger and fails with
    // "Illegal embedded sign character", marking the entire ALL_TABLES dump FAILED.
    // Reading via getInt bypasses the Date conversion.
    TableSchema schema = yearSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getInt(2)).thenReturn(2026);
    when(resultSet.wasNull()).thenReturn(false);

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(connection, "job-year", schema, (PrimaryKeyTuple) null, (PrimaryKeyTuple) null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst()).containsEntry("year_col", 2026L);
    // Must not route through naked getObject — that's the path that returns Date.
    org.mockito.Mockito.verify(resultSet, org.mockito.Mockito.never()).getObject(2);
    org.mockito.Mockito.verify(resultSet).getInt(2);
  }

  @Test
  void preservesNullYearValuesOnTheTypeAwareBranch() throws Exception {
    TableSchema schema = yearSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getInt(2)).thenReturn(0);
    when(resultSet.wasNull()).thenReturn(true);

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(connection, "job-year-null", schema, (PrimaryKeyTuple) null, (PrimaryKeyTuple) null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst()).containsEntry("year_col", null);
  }

  @Test
  void preservesNullTimestampValuesOnTheTypeAwareBranch() throws Exception {
    // A SQL NULL for a TIMESTAMP column must still propagate as a Java null rather than
    // crashing the dump — getTimestamp(col, cal) returns null in that case.
    TableSchema schema = timestampSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getTimestamp(org.mockito.ArgumentMatchers.eq(2), utcCalendarMatcher()))
        .thenReturn(null);

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(connection, "job-null-ts", schema, (PrimaryKeyTuple) null, (PrimaryKeyTuple) null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst()).containsEntry("updated_at", null);
  }

  private static java.util.Calendar utcCalendarMatcher() {
    return org.mockito.ArgumentMatchers.argThat(
        calendar -> calendar != null
            && "UTC".equals(calendar.getTimeZone().getID()));
  }

  @Test
  void returnsEmptyWithoutQueryingWhenNoTargetedKeysAreRequested() throws Exception {
    Connection connection = configuredConnection();

    assertThat(
            new JdbcMySqlChunkReader()
                .targetedPrimaryKeyTuples(connection, "job-4", numericSchema(), List.of()))
        .isEmpty();

    verifyNoInteractions(connection);
  }

  private static Connection configuredConnection() throws Exception {
    Connection connection = mock(Connection.class);
    return connection;
  }

  private static TableSchema numericSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema stringSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "string_widgets"),
        List.of(
            new ColumnDefinition("id", "varchar(255)", NeutralColumnType.STRING, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema schemaWithIgnoredColumn() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true),
            new ColumnDefinition("geom", "geometry", NeutralColumnType.UNSUPPORTED, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema compositeSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("tenant_id", "varchar(255)", NeutralColumnType.STRING, true, false),
            new ColumnDefinition("widget_id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema timestampSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("updated_at", "timestamp", NeutralColumnType.TIMESTAMP, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema datetimeSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("occurred_at", "datetime", NeutralColumnType.TIMESTAMP, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema datetimePrimaryKeySchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "dt_widgets"),
        List.of(
            new ColumnDefinition("occurred_at", "datetime", NeutralColumnType.TIMESTAMP, true, false),
            new ColumnDefinition("name", "varchar(64)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema timestampPrimaryKeySchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "ts_widgets"),
        List.of(
            new ColumnDefinition("updated_at", "timestamp", NeutralColumnType.TIMESTAMP, true, false),
            new ColumnDefinition("name", "varchar(64)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema timestampAndDatetimeCompositePrimaryKeySchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "ts_dt_widgets"),
        List.of(
            new ColumnDefinition("updated_at", "timestamp", NeutralColumnType.TIMESTAMP, true, 1, false),
            new ColumnDefinition("occurred_at", "datetime", NeutralColumnType.TIMESTAMP, true, 2, false),
            new ColumnDefinition("name", "varchar(64)", NeutralColumnType.STRING, false, 0, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema timeSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("observed_at", "time(6)", NeutralColumnType.TIME, false, false)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema yearSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("year_col", "year", NeutralColumnType.INTEGER, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }
}
