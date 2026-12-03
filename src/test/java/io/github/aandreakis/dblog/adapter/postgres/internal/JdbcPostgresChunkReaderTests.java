package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.ReconciliationResult;
import io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.reconcile.WindowReconciler;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.NeutralValueNormalizer;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.SchemaDriftException;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import org.junit.jupiter.api.Test;

class JdbcPostgresChunkReaderTests {
  @Test
  void readsTimetzAsOffsetTimeBeforeNeutralNormalization() throws Exception {
    TableSchema schema = timetzSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    OffsetTime sourceValue =
        OffsetTime.of(LocalTime.of(10, 15, 30), ZoneOffset.ofHours(2));

    when(connection.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getObject(2, OffsetTime.class)).thenReturn(sourceValue);

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(connection, "job-timetz", schema, null, null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst())
        .containsEntry("observed_at", LocalTime.of(10, 15, 30));
    verify(resultSet).getObject(2, OffsetTime.class);
  }

  /**
   * A bare {@code getObject} on a {@code time(n)} column hands back a {@link java.sql.Time}, whose
   * {@code toLocalTime()} drops the whole sub-second field. The pgoutput path parses the same value
   * from text and keeps microseconds, so the chunk row and the log event for one row disagree —
   * and where {@code TIME} is part of the primary key the in-window collision is missed and the
   * stale snapshot row survives. Read {@code TIME} type-aware, exactly as {@code timetz} already is.
   */
  @Test
  void readsPlainTimeWithSubSecondPrecision() throws Exception {
    TableSchema schema = timeSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    LocalTime sourceValue = LocalTime.of(10, 15, 30, 123_456_000);

    when(connection.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    // What an untyped read yields today: java.sql.Time cannot carry more than milliseconds.
    when(resultSet.getObject(2)).thenReturn(java.sql.Time.valueOf(sourceValue.withNano(0)));
    when(resultSet.getObject(2, LocalTime.class)).thenReturn(sourceValue);

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(connection, "job-time", schema, null, null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst()).containsEntry("observed_at", sourceValue);
  }

  @Test
  void readsTimestampWithoutTimeZoneAsLocalDateTimeAndReconcilesWithPgoutputInNonUtcZone()
      throws Exception {
    TimeZone originalDefault = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"));
    try {
      TableSchema schema = timestampWithoutTimeZonePrimaryKeySchema();
      Connection connection = configuredConnection();
      PreparedStatement statement = mock(PreparedStatement.class);
      ResultSet resultSet = mock(ResultSet.class);
      LocalDateTime wallClock = LocalDateTime.parse("2026-04-12T10:15:30.123456");

      when(connection.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
          .thenReturn(statement);
      when(statement.executeQuery()).thenReturn(resultSet);
      when(resultSet.next()).thenReturn(true, false);
      // Untyped getObject returns java.sql.Timestamp in pgJDBC; typed getObject returns LocalDateTime.
      when(resultSet.getObject(1)).thenReturn(java.sql.Timestamp.valueOf(wallClock));
      when(resultSet.getObject(1, LocalDateTime.class)).thenReturn(wallClock);
      when(resultSet.getObject(2)).thenReturn("stale-snapshot");

      Chunk chunk =
          new JdbcPostgresChunkReader()
              .nextTableChunk(connection, "job-pg-ts", schema, null, null, 1)
              .orElseThrow();

      assertThat(chunk.rows().getFirst().get("event_ts")).isEqualTo(wallClock);
      verify(resultSet).getObject(1, LocalDateTime.class);

      // Reconcile the chunk against a pgoutput DELETE whose text timestamp has no offset.
      Object pgoutputTs =
          NeutralValueNormalizer.normalize(
              schema.primaryKeyDefinitions().getFirst(), "2026-04-12 10:15:30.123456");
      ImmutableRowImage deletePk = ImmutableRowImage.of(Map.of("event_ts", pgoutputTs));
      ChangeEvent logDelete =
          new ChangeEvent(
              schema.tableId(),
              OperationType.DELETE,
              CaptureOrigin.LOG,
              deletePk,
              ImmutableRowImage.of(Map.of("event_ts", pgoutputTs, "payload", "stale-snapshot")),
              null,
              PostgresLsn.parse("0/200"),
              "tx-1",
              null,
              schema.primaryKeyHashFor(deletePk));

      WatermarkWindow window =
          new WatermarkWindow(new WatermarkToken("lw-1"), new WatermarkToken("hw-1"));
      TableId watermarkTable = WatermarkMetadata.tableIdFor("appdb");
      ChangeEvent lowEvent =
          new ChangeEvent(
              watermarkTable,
              OperationType.WATERMARK,
              CaptureOrigin.LOG,
              WatermarkMetadata.singletonPrimaryKey(),
              null,
              ImmutableRowImage.of(Map.of("run_id", "run-1", "token", "lw-1")),
              PostgresLsn.parse("0/100"),
              "tx-lw",
              null);
      ChangeEvent highEvent =
          new ChangeEvent(
              watermarkTable,
              OperationType.WATERMARK,
              CaptureOrigin.LOG,
              WatermarkMetadata.singletonPrimaryKey(),
              null,
              ImmutableRowImage.of(Map.of("run_id", "run-1", "token", "hw-1")),
              PostgresLsn.parse("0/300"),
              "tx-hw",
              null);

      ReconciliationResult result =
          new WindowReconciler(NoopTap.INSTANCE)
              .reconcile(chunk, window, List.of(lowEvent, logDelete, highEvent));

      // The in-window LOG DELETE must evict the stale SELECT row so only the DELETE is emitted.
      assertThat(result.emittedEvents()).containsExactly(logDelete);
    } finally {
      TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void readsTimestampWithTimeZoneAsOffsetDateTimeNormalizedToUtcInstant() throws Exception {
    TableSchema schema = timestampWithTimeZoneSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    OffsetDateTime sourceValue = OffsetDateTime.parse("2026-04-12T12:15:30.123456+02:00");

    when(connection.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getObject(2, OffsetDateTime.class)).thenReturn(sourceValue);

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(connection, "job-pg-tstz", schema, null, null, 1)
            .orElseThrow();

    assertThat(chunk.rows().getFirst())
        .containsEntry("created_at", Instant.parse("2026-04-12T10:15:30.123456Z"));
    verify(resultSet).getObject(2, OffsetDateTime.class);
  }

  @Test
  void readsOrderedTableChunkThroughJdbcAndUsesLookaheadForFinalChunk() throws Exception {
    TableSchema schema = schemaWithIgnoredColumn();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, true)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, true, false);
    when(resultSet.getObject(1)).thenReturn(1L, 2L, 3L);
    when(resultSet.getObject(2)).thenReturn("one", "two", "three");

    Optional<Chunk> chunk =
        new JdbcPostgresChunkReader()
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

    when(connection.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn(1L);
    when(resultSet.getObject(2)).thenReturn((Object) null);

    Chunk chunk =
        new JdbcPostgresChunkReader()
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

    when(connection.prepareStatement(PostgresSql.tableChunkReadSql(schema, true, true)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getObject(1)).thenReturn(10L, 20L);
    when(resultSet.getObject(2)).thenReturn("ten", "twenty");

    Chunk chunk =
        new JdbcPostgresChunkReader()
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
  void readsTargetedRepairKeysInCanonicalRequestedOrder() throws Exception {
    TableSchema schema = numericSchema();
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(PostgresSql.targetedPrimaryKeysReadSql(schema, 3)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getObject(1)).thenReturn(10L, 2L);
    when(resultSet.getObject(2)).thenReturn("ten", "two");

    Chunk chunk =
        new JdbcPostgresChunkReader()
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

    when(connection.prepareStatement(PostgresSql.targetedPrimaryKeysReadSql(schema, 1)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn("1a");
    when(resultSet.getObject(2)).thenReturn("coerced-match");

    assertThatThrownBy(
            () ->
                new JdbcPostgresChunkReader()
                    .targetedPrimaryKeyTuples(
                        connection, "job-3-drift", schema, schema.primaryKeyTuplesFromLiterals(List.of("1"))))
        .isInstanceOf(SchemaDriftException.class)
        .hasMessageContaining("neutral type");
  }

  @Test
  void buildsCompositePrimaryKeyChunkQueries() {
    TableSchema schema = compositeSchema();

    assertThat(PostgresSql.tableChunkReadSql(schema, true, true))
        .isEqualTo(
            "SELECT \"tenant_id\", \"widget_id\", \"name\" FROM \"public\".\"widgets\" WHERE (\"tenant_id\", \"widget_id\") > (?, ?) AND (\"tenant_id\", \"widget_id\") <= (?, ?) ORDER BY \"tenant_id\" ASC, \"widget_id\" ASC LIMIT ?");
    assertThat(PostgresSql.targetedPrimaryKeysReadSql(schema, 2))
        .isEqualTo(
            "SELECT \"tenant_id\", \"widget_id\", \"name\" FROM \"public\".\"widgets\" WHERE (\"tenant_id\", \"widget_id\") IN ((?, ?), (?, ?))");
    assertThat(PostgresSql.tableChunkReadSql(schema, true, true))
        .isSameAs(PostgresSql.tableChunkReadSql(schema, true, true));
    assertThat(PostgresSql.targetedPrimaryKeysReadSql(schema, 2))
        .isSameAs(PostgresSql.targetedPrimaryKeysReadSql(schema, 2));
  }

  @Test
  void returnsEmptyWithoutQueryingWhenNoTargetedKeysAreRequested() throws Exception {
    Connection connection = configuredConnection();

    assertThat(
            new JdbcPostgresChunkReader()
                .targetedPrimaryKeyTuples(connection, "job-4", numericSchema(), List.of()))
        .isEmpty();

    verifyNoInteractions(connection);
  }

  @Test
  void castsEnumPrimaryKeyPredicatesForSingleAndCompositeChunkAndTargetedQueries() {
    TableSchema singleEnumSchema =
        TableSchema.create(
            new TableId("appdb", "public", "status_counts"),
            List.of(
                new ColumnDefinition(
                    "status", "widget_status", NeutralColumnType.ENUM_STRING, true, false),
                new ColumnDefinition("total", "bigint", NeutralColumnType.INTEGER, false, false)),
            Instant.parse("2026-03-20T00:00:00Z"));
    TableSchema compositeEnumSchema =
        TableSchema.create(
            new TableId("appdb", "public", "order_states"),
            List.of(
                new ColumnDefinition("tenant_id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition(
                    "state", "billing.\"OrderState\"", NeutralColumnType.ENUM_STRING, true, false),
                new ColumnDefinition("note", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-03-20T00:00:00Z"));
    TableSchema unsafeEnumSchema =
        TableSchema.create(
            new TableId("appdb", "public", "bad_enum"),
            List.of(
                new ColumnDefinition(
                    "status",
                    "widget_status; DROP TABLE bad_enum",
                    NeutralColumnType.ENUM_STRING,
                    true,
                    false)),
            Instant.parse("2026-03-20T00:00:00Z"));

    assertThat(PostgresSql.tableChunkReadSql(singleEnumSchema, true, false))
        .isEqualTo(
            "SELECT \"status\", \"total\" FROM \"public\".\"status_counts\""
                + " WHERE \"status\" > CAST(? AS \"widget_status\")"
                + " ORDER BY \"status\" ASC LIMIT ?");
    assertThat(PostgresSql.tableChunkReadSql(singleEnumSchema, false, true))
        .isEqualTo(
            "SELECT \"status\", \"total\" FROM \"public\".\"status_counts\""
                + " WHERE \"status\" <= CAST(? AS \"widget_status\")"
                + " ORDER BY \"status\" ASC LIMIT ?");
    assertThat(PostgresSql.tableChunkReadSql(singleEnumSchema, true, true))
        .isEqualTo(
            "SELECT \"status\", \"total\" FROM \"public\".\"status_counts\""
                + " WHERE \"status\" > CAST(? AS \"widget_status\")"
                + " AND \"status\" <= CAST(? AS \"widget_status\")"
                + " ORDER BY \"status\" ASC LIMIT ?");
    assertThat(PostgresSql.targetedPrimaryKeysReadSql(singleEnumSchema, 2))
        .isEqualTo(
            "SELECT \"status\", \"total\" FROM \"public\".\"status_counts\""
                + " WHERE \"status\" IN (CAST(? AS \"widget_status\"), CAST(? AS \"widget_status\"))");
    assertThat(PostgresSql.tableChunkReadSql(compositeEnumSchema, true, true))
        .isEqualTo(
            "SELECT \"tenant_id\", \"state\", \"note\" FROM \"public\".\"order_states\""
                + " WHERE (\"tenant_id\", \"state\") > (?, CAST(? AS \"billing\".\"OrderState\"))"
                + " AND (\"tenant_id\", \"state\") <= (?, CAST(? AS \"billing\".\"OrderState\"))"
                + " ORDER BY \"tenant_id\" ASC, \"state\" ASC LIMIT ?");
    assertThat(PostgresSql.targetedPrimaryKeysReadSql(compositeEnumSchema, 2))
        .isEqualTo(
            "SELECT \"tenant_id\", \"state\", \"note\" FROM \"public\".\"order_states\""
                + " WHERE (\"tenant_id\", \"state\") IN"
                + " ((?, CAST(? AS \"billing\".\"OrderState\")),"
                + " (?, CAST(? AS \"billing\".\"OrderState\")))");
    assertThat(PostgresSql.targetedPrimaryKeyEquivalenceSql(compositeEnumSchema, 1, 2))
        .isEqualTo(
            "SELECT \"tenant_id\", \"state\","
                + " CASE WHEN (\"tenant_id\" = ? AND \"state\" = CAST(? AS \"billing\".\"OrderState\")) THEN 1 ELSE 0 END,"
                + " CASE WHEN (\"tenant_id\" = ? AND \"state\" = CAST(? AS \"billing\".\"OrderState\")) THEN 1 ELSE 0 END"
                + " FROM \"public\".\"order_states\""
                + " WHERE (\"tenant_id\", \"state\") IN ((?, CAST(? AS \"billing\".\"OrderState\")))");
    assertThatThrownBy(() -> PostgresSql.tableChunkReadSql(unsafeEnumSchema, true, false))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("enum type");
  }

  @Test
  void bindsEnumPrimaryKeyValuesViaSetStringInChunkAndTargetedReads() throws Exception {
    TableSchema singleEnumSchema =
        TableSchema.create(
            new TableId("appdb", "public", "status_counts"),
            List.of(
                new ColumnDefinition(
                    "status", "widget_status", NeutralColumnType.ENUM_STRING, true, false),
                new ColumnDefinition("total", "bigint", NeutralColumnType.INTEGER, false, false)),
            Instant.parse("2026-03-20T00:00:00Z"));
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(PostgresSql.tableChunkReadSql(singleEnumSchema, true, true)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, false);
    when(resultSet.getObject(1)).thenReturn("closed");
    when(resultSet.getObject(2)).thenReturn(7L);

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(
                connection,
                "job-enum",
                singleEnumSchema,
                singleEnumSchema.primaryKeyTupleFromLiteral("active"),
                singleEnumSchema.primaryKeyTupleFromLiteral("closed"),
                10)
            .orElseThrow();

    assertThat(chunk.rows()).singleElement().satisfies(row -> {
      assertThat(row.get("status")).isEqualTo("closed");
      assertThat(row.get("total")).isEqualTo(7L);
    });
    verify(statement).setString(1, "active");
    verify(statement).setString(2, "closed");
    verify(statement).setInt(3, 11);

    PreparedStatement targetedStatement = mock(PreparedStatement.class);
    ResultSet targetedResultSet = mock(ResultSet.class);
    when(connection.prepareStatement(PostgresSql.targetedPrimaryKeysReadSql(singleEnumSchema, 2)))
        .thenReturn(targetedStatement);
    when(targetedStatement.executeQuery()).thenReturn(targetedResultSet);
    when(targetedResultSet.next()).thenReturn(true, true, false);
    when(targetedResultSet.getObject(1)).thenReturn("active", "closed");
    when(targetedResultSet.getObject(2)).thenReturn(3L, 7L);

    Chunk targetedChunk =
        new JdbcPostgresChunkReader()
            .targetedPrimaryKeyTuples(
                connection,
                "job-enum-targeted",
                singleEnumSchema,
                singleEnumSchema.primaryKeyTuplesFromLiterals(List.of("active", "closed")))
            .orElseThrow();

    assertThat(targetedChunk.rows()).hasSize(2);
    assertThat(targetedChunk.rows().get(0))
        .containsEntry("status", "active")
        .containsEntry("total", 3L);
    assertThat(targetedChunk.rows().get(1))
        .containsEntry("status", "closed")
        .containsEntry("total", 7L);
    assertThat(targetedChunk.matchedRequestedPrimaryKeyTuples())
        .extracting(PrimaryKeyTuple::literal)
        .containsExactly("active", "closed");
    verify(targetedStatement).setString(1, "active");
    verify(targetedStatement).setString(2, "closed");
  }

  @Test
  void readsNonFiniteFloatAndNumericValuesWithoutFalseSchemaDrift() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "metrics"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("f4", "real", NeutralColumnType.FLOAT, false, true),
                new ColumnDefinition("f8", "double precision", NeutralColumnType.FLOAT, false, true),
                new ColumnDefinition("num", "numeric", NeutralColumnType.DECIMAL, false, true)),
            Instant.parse("2026-03-20T00:00:00Z"));
    Connection connection = configuredConnection();
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);

    when(connection.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getObject(1)).thenReturn(1L, 2L);
    when(resultSet.getObject(2)).thenReturn(Float.NaN, Float.NEGATIVE_INFINITY);
    when(resultSet.getObject(3)).thenReturn(Double.POSITIVE_INFINITY, Double.NaN);
    when(resultSet.getObject(4)).thenReturn(Double.NEGATIVE_INFINITY, "Infinity");

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(connection, "job-nan", schema, null, null, 10)
            .orElseThrow();

    assertThat(chunk.rows()).hasSize(2);
    assertThat(chunk.rows().get(0))
        .containsEntry("id", 1L)
        .containsEntry("f4", Double.NaN)
        .containsEntry("f8", Double.POSITIVE_INFINITY)
        .containsEntry("num", Double.NEGATIVE_INFINITY);
    assertThat(chunk.rows().get(1))
        .containsEntry("id", 2L)
        .containsEntry("f4", Double.NEGATIVE_INFINITY)
        .containsEntry("f8", Double.NaN)
        .containsEntry("num", Double.POSITIVE_INFINITY);
  }

  @Test
  void doesNotIssueNPlusOneQueriesWhenStringPrimaryKeyTargetedRepairHasManyMissingKeys()
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "collated_widgets"),
            List.of(
                new ColumnDefinition("id", "text", NeutralColumnType.STRING, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-03-20T00:00:00Z"));
    try (Connection raw =
            java.sql.DriverManager.getConnection(
                "jdbc:h2:mem:pg_targeted_nplus1;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;IGNORECASE=TRUE;DB_CLOSE_DELAY=-1");
        java.sql.Statement ddl = raw.createStatement()) {
      ddl.execute("CREATE SCHEMA IF NOT EXISTS \"public\"");
      ddl.execute(
          "CREATE TABLE \"public\".\"collated_widgets\" (\"id\" VARCHAR(64) PRIMARY KEY, \"name\" VARCHAR(64))");
      ddl.execute(
          "INSERT INTO \"public\".\"collated_widgets\" (\"id\", \"name\") VALUES ('present-0', 'zero'), ('a', 'alpha'), ('b', 'beta')");

      java.util.concurrent.atomic.AtomicInteger prepareCount =
          new java.util.concurrent.atomic.AtomicInteger();
      Connection counting = countingConnection(raw, prepareCount);
      JdbcPostgresChunkReader reader = new JdbcPostgresChunkReader();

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

      // Case 4: > 200 unmatched keys (250 missing + 2 present, with collation variant "B"
      // positioned in batch 2 after index 200) exercises multi-batch pagination cleanly.
      prepareCount.set(0);
      java.util.ArrayList<String> keys4 = new java.util.ArrayList<>();
      keys4.add("a");
      for (int i = 1; i <= 249; i++) {
        keys4.add("missing-page-" + i);
      }
      keys4.add("B");
      keys4.add("missing-page-250");
      Chunk chunk4 =
          reader
              .targetedPrimaryKeyTuples(
                  counting, "job-multibatch", schema, schema.primaryKeyTuplesFromLiterals(keys4))
              .orElseThrow();
      assertThat(chunk4.rows()).extracting(row -> row.get("id")).containsExactly("a", "b");
      assertThat(chunk4.matchedRequestedPrimaryKeyTuples())
          .extracting(PrimaryKeyTuple::literal)
          .containsExactly("a", "B");
      // 1 bulk IN query + 2 equivalence batches (200 keys + 51 keys)
      assertThat(prepareCount.get()).isEqualTo(3);
    }
  }

  @Test
  void failsWhenSourceEquivalenceMapsOneRequestedKeyToMultipleDistinctRows() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("appdb", "public", "collated_widgets"),
            List.of(
                new ColumnDefinition("id", "text", NeutralColumnType.STRING, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-03-20T00:00:00Z"));
    Connection connection = configuredConnection();
    PreparedStatement bulkStatement = mock(PreparedStatement.class);
    ResultSet bulkResultSet = mock(ResultSet.class);
    PreparedStatement eqStatement = mock(PreparedStatement.class);
    ResultSet eqResultSet = mock(ResultSet.class);

    when(connection.prepareStatement(PostgresSql.targetedPrimaryKeysReadSql(schema, 2)))
        .thenReturn(bulkStatement);
    when(bulkStatement.executeQuery()).thenReturn(bulkResultSet);
    when(bulkResultSet.next()).thenReturn(true, true, false);
    when(bulkResultSet.getObject(1)).thenReturn("a", "a ");
    when(bulkResultSet.getObject(2)).thenReturn("first", "second");

    when(connection.prepareStatement(PostgresSql.targetedPrimaryKeyEquivalenceSql(schema, 2, 2)))
        .thenReturn(eqStatement);
    when(eqStatement.executeQuery()).thenReturn(eqResultSet);
    when(eqResultSet.next()).thenReturn(true, true, false);
    when(eqResultSet.getObject(1)).thenReturn("a", "a ");
    when(eqResultSet.getInt(2)).thenReturn(1, 1);
    when(eqResultSet.getInt(3)).thenReturn(0, 0);

    JdbcPostgresChunkReader reader = new JdbcPostgresChunkReader();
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

  private static Connection countingConnection(
      Connection delegate, java.util.concurrent.atomic.AtomicInteger prepareCount) {
    return (Connection)
        java.lang.reflect.Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
              if ("prepareStatement".equals(method.getName())) {
                prepareCount.incrementAndGet();
              }
              try {
                return method.invoke(delegate, args);
              } catch (java.lang.reflect.InvocationTargetException ex) {
                throw ex.getCause();
              }
            });
  }

  private static Connection configuredConnection() throws Exception {
    return mock(Connection.class);
  }

  private static TableSchema numericSchema() {
    return TableSchema.create(
        new TableId("appdb", "public", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-20T00:00:00Z"));
  }

  private static TableSchema timetzSchema() {
    return TableSchema.create(
        new TableId("appdb", "public", "timed_widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition(
                "observed_at", "time with time zone", NeutralColumnType.TIME, false, false)),
        Instant.parse("2026-03-20T00:00:00Z"));
  }

  private static TableSchema timeSchema() {
    return TableSchema.create(
        new TableId("appdb", "public", "timed_widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("observed_at", "time(6)", NeutralColumnType.TIME, false, false)),
        Instant.parse("2026-03-20T00:00:00Z"));
  }

  private static TableSchema timestampWithoutTimeZonePrimaryKeySchema() {
    return TableSchema.create(
        new TableId("appdb", "public", "ts_events"),
        List.of(
            new ColumnDefinition(
                "event_ts",
                "timestamp(6) without time zone",
                NeutralColumnType.TIMESTAMP,
                true,
                false),
            new ColumnDefinition("payload", "text", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-20T00:00:00Z"));
  }

  private static TableSchema timestampWithTimeZoneSchema() {
    return TableSchema.create(
        new TableId("appdb", "public", "tstz_events"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition(
                "created_at",
                "timestamp(6) with time zone",
                NeutralColumnType.TIMESTAMP,
                false,
                false)),
        Instant.parse("2026-03-20T00:00:00Z"));
  }

  private static TableSchema schemaWithIgnoredColumn() {
    return TableSchema.create(
        new TableId("appdb", "public", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true),
            new ColumnDefinition("geom", "geometry", NeutralColumnType.UNSUPPORTED, false, true)),
        Instant.parse("2026-03-20T00:00:00Z"));
  }

  private static TableSchema compositeSchema() {
    return TableSchema.create(
        new TableId("appdb", "public", "widgets"),
        List.of(
            new ColumnDefinition("tenant_id", "text", NeutralColumnType.STRING, true, false),
            new ColumnDefinition("widget_id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-20T00:00:00Z"));
  }
}
