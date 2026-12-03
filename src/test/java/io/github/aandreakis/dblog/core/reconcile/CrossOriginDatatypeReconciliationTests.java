package io.github.aandreakis.dblog.core.reconcile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import io.github.aandreakis.dblog.adapter.mysql.MySqlBinlogTransaction;
import io.github.aandreakis.dblog.adapter.mysql.MySqlDialect;
import io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition;
import io.github.aandreakis.dblog.adapter.mysql.internal.JdbcMySqlChunkReader;
import io.github.aandreakis.dblog.adapter.mysql.internal.MySqlBinlogMessage;
import io.github.aandreakis.dblog.adapter.mysql.internal.MySqlBinlogSession;
import io.github.aandreakis.dblog.adapter.mysql.internal.MySqlBinlogStream;
import io.github.aandreakis.dblog.adapter.mysql.internal.MySqlSql;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.adapter.postgres.PostgresPgoutputTransaction;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceCheckpointStore;
import io.github.aandreakis.dblog.adapter.postgres.internal.JdbcPostgresChunkReader;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresPgoutputStream;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresSql;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresTransactionStreamingSession;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.sink.jdbc.JdbcApplyChangeEventSink;
import io.github.aandreakis.dblog.sink.jdbc.JdbcApplyTargetDialect;
import io.github.aandreakis.dblog.sink.jdbc.TargetTableResolver;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Calendar;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

/**
 * Cross-origin SELECT-vs-LOG datatype parity tests driving real adapter chunk readers, real
 * streaming log decoders, real {@link WindowReconciler}, and real {@link JdbcApplyChangeEventSink}
 * without synthetic hand-normalized fixtures.
 */
class CrossOriginDatatypeReconciliationTests {
  private static final Instant TX_TIME = Instant.parse("2026-04-18T15:00:00Z");
  private static final Instant PG_EPOCH = Instant.parse("2000-01-01T00:00:00Z");
  private static final String UNCHANGED_TOAST = new String("UNCHANGED_TOAST");

  @TempDir Path tempDir;

  // ---------------------------------------------------------------------------
  // PostgreSQL SELECT vs pgoutput LOG parity
  // ---------------------------------------------------------------------------

  @Test
  void postgresTimestampWithoutTimeZonePkAndNonPkReconcileUnderEuropeBerlinDstGap()
      throws Exception {
    withJvmTimeZone(
        "Europe/Berlin",
        () -> {
          TableId tableId = new TableId("appdb", "public", "ts_events");
          TableSchema schema =
              TableSchema.create(
                  tableId,
                  List.of(
                      new ColumnDefinition(
                          "event_ts",
                          "timestamp without time zone",
                          NeutralColumnType.TIMESTAMP,
                          true,
                          false),
                      new ColumnDefinition(
                          "updated_ts",
                          "timestamp without time zone",
                          NeutralColumnType.TIMESTAMP,
                          false,
                          false),
                      new ColumnDefinition("label", "text", NeutralColumnType.STRING, false, false)),
                  TX_TIME);

          // 2026-03-29 02:30:00 falls inside the Europe/Berlin spring-forward DST gap.
          LocalDateTime collidingTs = LocalDateTime.parse("2026-03-29T02:30:00.123456");
          LocalDateTime survivingTs = LocalDateTime.parse("2026-03-29T04:15:00.654321");
          LocalDateTime updatedWallClock = LocalDateTime.parse("2026-03-29T02:45:00.000111");

          Connection pgConn = mock(Connection.class);
          PreparedStatement stmt = mock(PreparedStatement.class);
          ResultSet rs = mock(ResultSet.class);
          when(pgConn.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
              .thenReturn(stmt);
          when(stmt.executeQuery()).thenReturn(rs);
          when(rs.next()).thenReturn(true, true, false);
          // Match pgJDBC: untyped getObject returns java.sql.Timestamp; typed returns LocalDateTime.
          when(rs.getObject(1))
              .thenReturn(Timestamp.valueOf(collidingTs), Timestamp.valueOf(survivingTs));
          when(rs.getObject(1, LocalDateTime.class)).thenReturn(collidingTs, survivingTs);
          when(rs.getObject(2))
              .thenReturn(Timestamp.valueOf(collidingTs), Timestamp.valueOf(survivingTs));
          when(rs.getObject(2, LocalDateTime.class)).thenReturn(collidingTs, survivingTs);
          when(rs.getObject(3)).thenReturn("stale-snapshot", "surviving-snapshot");

          Chunk chunk =
              new JdbcPostgresChunkReader()
                  .nextTableChunk(pgConn, "job-pg-ts", schema, null, null, 10)
                  .orElseThrow();

          assertThat(chunk.rows().get(0).get("event_ts")).isEqualTo(collidingTs);
          assertThat(chunk.rows().get(0).get("updated_ts")).isEqualTo(collidingTs);

          // Real pgoutput wire frames: LOW -> UPDATE colliding row -> HIGH.
          List<ChangeEvent> logEvents =
              decodePgoutputTransactions(
                  "pg-ts-state",
                  List.of(schema),
                  List.of(
                      pgWatermarkRelation(99),
                      pgRelation(
                          10,
                          "public",
                          "ts_events",
                          'f',
                          pgCol("event_ts", true, 1114),
                          pgCol("updated_ts", false, 1114),
                          pgCol("label", false, 25)),
                      pgBegin("0/100", 1),
                      pgUpdate(99, pgTuple("1", null, null), pgTuple("1", "run-pg", "lw-1")),
                      pgUpdate(
                          10,
                          pgTuple(
                              "2026-03-29 02:30:00.123456",
                              "2026-03-29 02:30:00.123456",
                              "stale-snapshot"),
                          pgTuple(
                              "2026-03-29 02:30:00.123456",
                              "2026-03-29 02:45:00.000111",
                              "live-winner")),
                      pgUpdate(99, pgTuple("1", "run-pg", "lw-1"), pgTuple("1", "run-pg", "hw-1")),
                      pgCommit("0/120", "0/130")),
                  Arrays.asList(
                      null, null, null, null, null, null, PostgresLsn.parse("0/130")));

          ReconciliationResult reconciled =
              new WindowReconciler(NoopTap.INSTANCE)
                  .reconcile(
                      chunk,
                      new WatermarkWindow(new WatermarkToken("lw-1"), new WatermarkToken("hw-1")),
                      logEvents,
                      "run-pg");

          assertThat(reconciled.chunkCompleted()).isTrue();
          assertThat(reconciled.emittedEvents()).hasSize(2);
          ChangeEvent liveUpdate = reconciled.emittedEvents().get(0);
          ChangeEvent survivingSelect = reconciled.emittedEvents().get(1);
          assertThat(liveUpdate.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
          assertThat(liveUpdate.primaryKey().get("event_ts")).isEqualTo(collidingTs);
          assertThat(liveUpdate.afterRow().get("updated_ts")).isEqualTo(updatedWallClock);
          assertThat(liveUpdate.afterRow().get("label")).isEqualTo("live-winner");
          assertThat(survivingSelect.captureOrigin()).isEqualTo(CaptureOrigin.SELECT);
          assertThat(survivingSelect.primaryKey().get("event_ts")).isEqualTo(survivingTs);

          // Apply both events through real JdbcApplyChangeEventSink and verify LocalDateTime bind.
          SinkCapture capture =
              applyToSink(
                  JdbcApplyTargetDialect.POSTGRES,
                  tableId,
                  List.of(
                      targetCol(
                          "event_ts",
                          "timestamp without time zone",
                          NeutralColumnType.TIMESTAMP,
                          true,
                          1,
                          false,
                          "pg_catalog",
                          "timestamp",
                          "b"),
                      targetCol(
                          "updated_ts",
                          "timestamp without time zone",
                          NeutralColumnType.TIMESTAMP,
                          false,
                          0,
                          false,
                          "pg_catalog",
                          "timestamp",
                          "b"),
                      targetCol(
                          "label",
                          "text",
                          NeutralColumnType.STRING,
                          false,
                          0,
                          false,
                          "pg_catalog",
                          "text",
                          "b")),
                  reconciled.emittedEvents());
          PreparedStatement upsert = capture.statements.getFirst();
          verify(upsert, times(2)).addBatch();
          verify(upsert).setObject(1, collidingTs);
          verify(upsert).setObject(2, updatedWallClock);
          verify(upsert).setObject(1, survivingTs);
        });
  }

  @Test
  void postgresTimestamptzShortAndCompactOffsetsReconcileAsUtcInstants() throws Exception {
    TableId tableId = new TableId("appdb", "public", "tz_events");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition(
                    "ts_pk", "timestamp with time zone", NeutralColumnType.TIMESTAMP, true, false),
                new ColumnDefinition(
                    "created_at",
                    "timestamp with time zone",
                    NeutralColumnType.TIMESTAMP,
                    false,
                    false),
                new ColumnDefinition("note", "text", NeutralColumnType.STRING, false, false)),
            TX_TIME);

    Instant expectedInstant = Instant.parse("2026-04-18T15:00:00Z");
    Instant secondInstant = Instant.parse("2026-04-18T16:00:00Z");
    Instant updatedCreatedAt = Instant.parse("2026-04-18T15:30:00Z");

    Connection pgConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(pgConn.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, false);
    when(rs.getObject(1, OffsetDateTime.class))
        .thenReturn(
            OffsetDateTime.parse("2026-04-18T15:00:00+00:00"),
            OffsetDateTime.parse("2026-04-18T18:00:00+02:00"));
    when(rs.getObject(1))
        .thenReturn(Timestamp.from(expectedInstant), Timestamp.from(secondInstant));
    when(rs.getObject(2, OffsetDateTime.class))
        .thenReturn(
            OffsetDateTime.parse("2026-04-18T20:30:00+05:30"),
            OffsetDateTime.parse("2026-04-18T16:00:00+00:00"));
    when(rs.getObject(2))
        .thenReturn(Timestamp.from(expectedInstant), Timestamp.from(secondInstant));
    when(rs.getObject(3)).thenReturn("stale-tz", "keep-tz");

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(pgConn, "job-pg-tz", schema, null, null, 10)
            .orElseThrow();

    assertThat(chunk.rows().get(0).get("ts_pk")).isInstanceOf(Instant.class).isEqualTo(expectedInstant);
    assertThat(chunk.rows().get(0).get("created_at"))
        .isInstanceOf(Instant.class)
        .isEqualTo(expectedInstant);

    // PG wire text uses short (+00, +02) and compact (+0530) offsets.
    List<ChangeEvent> logEvents =
        decodePgoutputTransactions(
            "pg-tz-state",
            List.of(schema),
            List.of(
                pgWatermarkRelation(99),
                pgRelation(
                    11,
                    "public",
                    "tz_events",
                    'f',
                    pgCol("ts_pk", true, 1184),
                    pgCol("created_at", false, 1184),
                    pgCol("note", false, 25)),
                pgBegin("0/200", 2),
                pgUpdate(99, pgTuple("1", null, null), pgTuple("1", "run-pg", "lw-tz")),
                pgUpdate(
                    11,
                    pgTuple("2026-04-18 17:00:00+02", "2026-04-18 15:00:00+00", "stale-tz"),
                    pgTuple("2026-04-18 20:30:00+0530", "2026-04-18 21:00:00+0530", "live-tz")),
                pgUpdate(99, pgTuple("1", "run-pg", "lw-tz"), pgTuple("1", "run-pg", "hw-tz")),
                pgCommit("0/220", "0/230")),
            Arrays.asList(null, null, null, null, null, null, PostgresLsn.parse("0/230")));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-tz"), new WatermarkToken("hw-tz")),
                logEvents,
                "run-pg");

    assertThat(reconciled.emittedEvents()).hasSize(2);
    ChangeEvent liveEvent = reconciled.emittedEvents().get(0);
    assertThat(liveEvent.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
    assertThat(liveEvent.primaryKey().get("ts_pk"))
        .isInstanceOf(Instant.class)
        .isEqualTo(expectedInstant);
    assertThat(liveEvent.afterRow().get("created_at"))
        .isInstanceOf(Instant.class)
        .isEqualTo(updatedCreatedAt);
    assertThat(reconciled.emittedEvents().get(1).primaryKey().get("ts_pk"))
        .isInstanceOf(Instant.class)
        .isEqualTo(secondInstant);

    SinkCapture capture =
        applyToSink(
            JdbcApplyTargetDialect.POSTGRES,
            tableId,
            List.of(
                targetCol(
                    "ts_pk",
                    "timestamp with time zone",
                    NeutralColumnType.TIMESTAMP,
                    true,
                    1,
                    false,
                    "pg_catalog",
                    "timestamptz",
                    "b"),
                targetCol(
                    "created_at",
                    "timestamp with time zone",
                    NeutralColumnType.TIMESTAMP,
                    false,
                    0,
                    false,
                    "pg_catalog",
                    "timestamptz",
                    "b"),
                targetCol(
                    "note",
                    "text",
                    NeutralColumnType.STRING,
                    false,
                    0,
                    false,
                    "pg_catalog",
                    "text",
                    "b")),
            reconciled.emittedEvents());
    verify(capture.statements.getFirst())
        .setObject(1, OffsetDateTime.ofInstant(expectedInstant, ZoneOffset.UTC));
    verify(capture.statements.getFirst())
        .setObject(2, OffsetDateTime.ofInstant(updatedCreatedAt, ZoneOffset.UTC));
  }

  @Test
  void postgresEnumPkChunkReadReconcilesDeleteAndCastsEnumOnTargetDelete() throws Exception {
    TableId tableId = new TableId("appdb", "public", "enum_orders");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition(
                    "status", "public.order_status", NeutralColumnType.ENUM_STRING, true, false),
                new ColumnDefinition("label", "text", NeutralColumnType.STRING, false, false)),
            TX_TIME);

    String expectedChunkSql = PostgresSql.tableChunkReadSql(schema, true, true);
    assertThat(expectedChunkSql).contains("CAST(? AS \"public\".\"order_status\")");

    Connection pgConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(pgConn.prepareStatement(expectedChunkSql)).thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, false);
    when(rs.getObject(1)).thenReturn("active", "pending");
    when(rs.getObject(2)).thenReturn("to-be-deleted", "still-alive");

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(
                pgConn,
                "job-pg-enum",
                schema,
                schema.primaryKeyTupleFromLiteral("archived"),
                schema.primaryKeyTupleFromLiteral("pending"),
                10)
            .orElseThrow();
    verify(stmt).setString(1, "archived");
    verify(stmt).setString(2, "pending");

    List<ChangeEvent> logEvents =
        decodePgoutputTransactions(
            "pg-enum-state",
            List.of(schema),
            List.of(
                pgWatermarkRelation(99),
                pgRelation(
                    12,
                    "public",
                    "enum_orders",
                    'f',
                    pgCol("status", true, 16384),
                    pgCol("label", false, 25)),
                pgBegin("0/300", 3),
                pgUpdate(99, pgTuple("1", null, null), pgTuple("1", "run-pg", "lw-enum")),
                pgDelete(12, pgTuple("active", "to-be-deleted")),
                pgUpdate(99, pgTuple("1", "run-pg", "lw-enum"), pgTuple("1", "run-pg", "hw-enum")),
                pgCommit("0/320", "0/330")),
            Arrays.asList(null, null, null, null, null, null, PostgresLsn.parse("0/330")));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-enum"), new WatermarkToken("hw-enum")),
                logEvents,
                "run-pg");

    // In-window LOG DELETE evicted "active" from the chunk; only DELETE(active) + SELECT(pending) emit.
    assertThat(reconciled.emittedEvents()).hasSize(2);
    assertThat(reconciled.emittedEvents().get(0).operationType()).isEqualTo(OperationType.DELETE);
    assertThat(reconciled.emittedEvents().get(0).primaryKey().get("status")).isEqualTo("active");
    assertThat(reconciled.emittedEvents().get(1).captureOrigin()).isEqualTo(CaptureOrigin.SELECT);
    assertThat(reconciled.emittedEvents().get(1).primaryKey().get("status")).isEqualTo("pending");

    SinkCapture capture =
        applyToSink(
            JdbcApplyTargetDialect.POSTGRES,
            tableId,
            List.of(
                targetCol(
                    "status",
                    "public.order_status",
                    NeutralColumnType.ENUM_STRING,
                    true,
                    1,
                    false,
                    "public",
                    "order_status",
                    "e"),
                targetCol(
                    "label",
                    "text",
                    NeutralColumnType.STRING,
                    false,
                    0,
                    false,
                    "pg_catalog",
                    "text",
                    "b")),
            reconciled.emittedEvents());
    assertThat(capture.sqls).hasSize(2);
    assertThat(capture.sqls.get(0))
        .isEqualTo(
            "DELETE FROM \"public\".\"enum_orders\" WHERE \"status\" = CAST(? AS \"public\".\"order_status\")");
    assertThat(capture.sqls.get(1))
        .contains("VALUES (CAST(? AS \"public\".\"order_status\"), ?)");
    verify(capture.statements.get(0)).setString(1, "active");
    verify(capture.statements.get(1)).setString(1, "pending");
  }

  @Test
  void postgresUnchangedToastUpdatePreservesFullPayloadThroughReconcilerAndSink()
      throws Exception {
    TableId tableId = new TableId("appdb", "public", "documents");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("status", "text", NeutralColumnType.STRING, false, false),
                new ColumnDefinition("body", "text", NeutralColumnType.STRING, false, true)),
            TX_TIME);

    String largeToastBody = "payload-".repeat(400); // 3,200 bytes (> 2 KB TOAST threshold)
    Connection pgConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(pgConn.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, false);
    when(rs.getObject(1)).thenReturn(1L);
    when(rs.getObject(2)).thenReturn("draft");
    when(rs.getObject(3)).thenReturn(largeToastBody);

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(pgConn, "job-pg-toast", schema, null, null, 10)
            .orElseThrow();

    List<ChangeEvent> logEvents =
        decodePgoutputTransactions(
            "pg-toast-state",
            List.of(schema),
            List.of(
                pgWatermarkRelation(99),
                pgRelation(
                    13,
                    "public",
                    "documents",
                    'f',
                    pgCol("id", true, 20),
                    pgCol("status", false, 25),
                    pgCol("body", false, 25)),
                pgBegin("0/400", 4),
                pgUpdate(99, pgTuple("1", null, null), pgTuple("1", "run-pg", "lw-toast")),
                pgUpdateWithMarkers(
                    13,
                    pgTuple("1", "draft", largeToastBody),
                    pgTuple("1", "published", UNCHANGED_TOAST)),
                pgUpdate(99, pgTuple("1", "run-pg", "lw-toast"), pgTuple("1", "run-pg", "hw-toast")),
                pgCommit("0/420", "0/430")),
            Arrays.asList(null, null, null, null, null, null, PostgresLsn.parse("0/430")));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-toast"), new WatermarkToken("hw-toast")),
                logEvents,
                "run-pg");

    assertThat(reconciled.emittedEvents()).singleElement().satisfies(event -> {
      assertThat(event.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
      assertThat(event.afterRow().get("status")).isEqualTo("published");
      assertThat(event.afterRow().get("body")).isEqualTo(largeToastBody);
    });

    SinkCapture capture =
        applyToSink(
            JdbcApplyTargetDialect.POSTGRES,
            tableId,
            List.of(
                targetCol("id", "bigint", NeutralColumnType.INTEGER, true, 1, false, "pg_catalog", "int8", "b"),
                targetCol("status", "text", NeutralColumnType.STRING, false, 0, false, "pg_catalog", "text", "b"),
                targetCol("body", "text", NeutralColumnType.STRING, false, 0, true, "pg_catalog", "text", "b")),
            reconciled.emittedEvents());
    verify(capture.statements.getFirst()).setString(3, largeToastBody);
  }

  @Test
  void postgresFloat8NonFiniteValuesMatchAcrossSelectPgoutputAndTargetSink() throws Exception {
    TableId tableId = new TableId("appdb", "public", "measurements");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition(
                    "reading", "double precision", NeutralColumnType.FLOAT, false, true)),
            TX_TIME);

    Connection pgConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(pgConn.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, true, false);
    when(rs.getObject(1)).thenReturn(1L, 2L, 3L);
    when(rs.getObject(2))
        .thenReturn(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY);

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(pgConn, "job-pg-float", schema, null, null, 10)
            .orElseThrow();

    assertThat(chunk.rows().get(0).get("reading")).isEqualTo(Double.NaN);
    assertThat(chunk.rows().get(1).get("reading")).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(chunk.rows().get(2).get("reading")).isEqualTo(Double.NEGATIVE_INFINITY);

    List<ChangeEvent> logEvents =
        decodePgoutputTransactions(
            "pg-float-state",
            List.of(schema),
            List.of(
                pgWatermarkRelation(99),
                pgRelation(
                    14,
                    "public",
                    "measurements",
                    'f',
                    pgCol("id", true, 20),
                    pgCol("reading", false, 701)),
                pgBegin("0/500", 5),
                pgUpdate(99, pgTuple("1", null, null), pgTuple("1", "run-pg", "lw-flt")),
                pgUpdate(14, pgTuple("1", "NaN"), pgTuple("1", "-Infinity")),
                pgInsert(14, pgTuple("4", "Infinity")),
                pgUpdate(99, pgTuple("1", "run-pg", "lw-flt"), pgTuple("1", "run-pg", "hw-flt")),
                pgCommit("0/520", "0/530")),
            Arrays.asList(null, null, null, null, null, null, null, PostgresLsn.parse("0/530")));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-flt"), new WatermarkToken("hw-flt")),
                logEvents,
                "run-pg");

    // id=1 evicted by LOG UPDATE; id=4 LOG INSERT; id=2 (+Inf) and id=3 (-Inf) survive SELECT.
    assertThat(reconciled.emittedEvents()).hasSize(4);
    assertThat(reconciled.emittedEvents().get(0).afterRow().get("reading"))
        .isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(reconciled.emittedEvents().get(1).afterRow().get("reading"))
        .isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(reconciled.emittedEvents().get(2).afterRow().get("reading"))
        .isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(reconciled.emittedEvents().get(3).afterRow().get("reading"))
        .isEqualTo(Double.NEGATIVE_INFINITY);

    SinkCapture capture =
        applyToSink(
            JdbcApplyTargetDialect.POSTGRES,
            tableId,
            List.of(
                targetCol("id", "bigint", NeutralColumnType.INTEGER, true, 1, false, "pg_catalog", "int8", "b"),
                targetCol("reading", "double precision", NeutralColumnType.FLOAT, false, 0, true, "pg_catalog", "float8", "b")),
            reconciled.emittedEvents());
    verify(capture.statements.getFirst(), times(4)).addBatch();
    verify(capture.statements.getFirst(), times(2)).setDouble(2, Double.POSITIVE_INFINITY);
    verify(capture.statements.getFirst(), times(2)).setDouble(2, Double.NEGATIVE_INFINITY);
  }

  @Test
  void postgresScaleEquivalentNumericPrimaryKeysReconcileAndDedupeInSingleSinkBatch()
      throws Exception {
    TableId tableId = new TableId("appdb", "public", "balances");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition("id", "numeric", NeutralColumnType.DECIMAL, true, false),
                new ColumnDefinition("label", "text", NeutralColumnType.STRING, false, false)),
            TX_TIME);

    Connection pgConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(pgConn.prepareStatement(PostgresSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, false);
    when(rs.getObject(1)).thenReturn(new BigDecimal("1.0"));
    when(rs.getObject(2)).thenReturn("snapshot-scale-1");

    Chunk chunk =
        new JdbcPostgresChunkReader()
            .nextTableChunk(pgConn, "job-pg-num", schema, null, null, 10)
            .orElseThrow();

    // Scale-only PK update (1.0 -> 1.00) must NOT fail closed as PK mutation and MUST evict 1.0.
    List<ChangeEvent> logEvents =
        decodePgoutputTransactions(
            "pg-num-state",
            List.of(schema),
            List.of(
                pgWatermarkRelation(99),
                pgRelation(
                    15,
                    "public",
                    "balances",
                    'f',
                    pgCol("id", true, 1700),
                    pgCol("label", false, 25)),
                pgBegin("0/600", 6),
                pgUpdate(99, pgTuple("1", null, null), pgTuple("1", "run-pg", "lw-num")),
                pgUpdate(15, pgTuple("1.0", "snapshot-scale-1"), pgTuple("1.00", "live-scale-2")),
                pgUpdate(99, pgTuple("1", "run-pg", "lw-num"), pgTuple("1", "run-pg", "hw-num")),
                pgCommit("0/620", "0/630")),
            Arrays.asList(null, null, null, null, null, null, PostgresLsn.parse("0/630")));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-num"), new WatermarkToken("hw-num")),
                logEvents,
                "run-pg");

    assertThat(reconciled.emittedEvents()).singleElement().satisfies(event -> {
      assertThat(event.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
      assertThat(event.afterRow().get("label")).isEqualTo("live-scale-2");
    });

    // Verify JdbcApplyChangeEventSink dedupes scale-equivalent 1.0 vs 1.00 in one batch so
    // PostgreSQL ON CONFLICT DO UPDATE never sees the same PK twice (SQLSTATE 21000).
    ChangeEvent firstBatchEvent =
        new ChangeEvent(
            tableId,
            OperationType.INSERT,
            CaptureOrigin.LOG,
            ImmutableRowImage.of(Map.of("id", new BigDecimal("1.0"))),
            null,
            ImmutableRowImage.of(Map.of("id", new BigDecimal("1.0"), "label", "earlier")),
            PostgresLsn.parse("0/640"),
            "tx-a",
            null);
    ChangeEvent secondBatchEvent =
        new ChangeEvent(
            tableId,
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            ImmutableRowImage.of(Map.of("id", new BigDecimal("1.00"))),
            ImmutableRowImage.of(Map.of("id", new BigDecimal("1.0"), "label", "earlier")),
            ImmutableRowImage.of(Map.of("id", new BigDecimal("1.00"), "label", "latest-wins")),
            PostgresLsn.parse("0/650"),
            "tx-b",
            null);

    SinkCapture capture =
        applyToSink(
            JdbcApplyTargetDialect.POSTGRES,
            tableId,
            List.of(
                targetCol("id", "numeric", NeutralColumnType.DECIMAL, true, 1, false, "pg_catalog", "numeric", "b"),
                targetCol("label", "text", NeutralColumnType.STRING, false, 0, false, "pg_catalog", "text", "b")),
            List.of(firstBatchEvent, secondBatchEvent));
    verify(capture.statements.getFirst(), times(1)).addBatch();
    verify(capture.statements.getFirst()).setString(2, "latest-wins");
    verify(capture.statements.getFirst(), never()).setString(2, "earlier");
  }

  // ---------------------------------------------------------------------------
  // MySQL SELECT vs binlog LOG parity
  // ---------------------------------------------------------------------------

  @Test
  void mysqlDatetimePkAndNonPkReconcileUnderEuropeBerlinDstGap() throws Exception {
    withJvmTimeZone(
        "Europe/Berlin",
        () -> {
          TableId tableId = new TableId("mysql-src", "appdb", "dt_events");
          TableSchema schema =
              TableSchema.create(
                  tableId,
                  List.of(
                      new ColumnDefinition(
                          "event_dt", "datetime(3)", NeutralColumnType.TIMESTAMP, true, false),
                      new ColumnDefinition(
                          "updated_dt", "datetime(3)", NeutralColumnType.TIMESTAMP, false, false),
                      new ColumnDefinition(
                          "label", "varchar(64)", NeutralColumnType.STRING, false, false)),
                  TX_TIME);

          LocalDateTime collidingDt = LocalDateTime.parse("2026-03-29T02:30:00.123");
          LocalDateTime survivingDt = LocalDateTime.parse("2026-03-29T04:15:00.456");
          LocalDateTime updatedDt = LocalDateTime.parse("2026-03-29T02:45:00.789");

          Connection mysqlConn = mock(Connection.class);
          PreparedStatement stmt = mock(PreparedStatement.class);
          ResultSet rs = mock(ResultSet.class);
          String chunkSql = MySqlSql.tableChunkReadSql(schema, true, false);
          when(mysqlConn.prepareStatement(chunkSql)).thenReturn(stmt);
          when(stmt.executeQuery()).thenReturn(rs);
          when(rs.next()).thenReturn(true, true, false);
          when(rs.getObject(1, LocalDateTime.class)).thenReturn(collidingDt, survivingDt);
          when(rs.getObject(1)).thenReturn(collidingDt, survivingDt);
          when(rs.getObject(2, LocalDateTime.class)).thenReturn(collidingDt, survivingDt);
          when(rs.getObject(2)).thenReturn(collidingDt, survivingDt);
          when(rs.getObject(3)).thenReturn("stale-dt", "surviving-dt");

          Chunk chunk =
              new JdbcMySqlChunkReader()
                  .nextTableChunk(
                      mysqlConn,
                      "job-mysql-dt",
                      schema,
                      schema.primaryKeyTupleFromLiteral("2026-03-29T02:00:00"),
                      null,
                      10)
                  .orElseThrow();
          // Verify keyset bound binds LocalDateTime directly (never Timestamp.valueOf!).
          verify(stmt).setObject(1, LocalDateTime.parse("2026-03-29T02:00:00"));

          // mysql-binlog-connector-java emits DATETIME as java.util.Date with UTC epoch millis.
          java.util.Date binlogColliding =
              new java.util.Date(collidingDt.toInstant(ZoneOffset.UTC).toEpochMilli());
          java.util.Date binlogUpdated =
              new java.util.Date(updatedDt.toInstant(ZoneOffset.UTC).toEpochMilli());

          List<ChangeEvent> logEvents =
              decodeMySqlTransactions(
                  List.of(schema),
                  List.of(
                      new MySqlBinlogMessage.TableMap(
                          99L, "dblog_meta", "watermarks", mysqlPos(100), TX_TIME),
                      new MySqlBinlogMessage.TableMap(
                          7L, "appdb", "dt_events", mysqlPos(101), TX_TIME),
                      new MySqlBinlogMessage.Gtid("uuid:dt-1", mysqlPos(102), TX_TIME),
                      new MySqlBinlogMessage.UpdateRows(
                          99L,
                          List.of(
                              new MySqlBinlogMessage.RowChange(
                                  new Object[] {1L, null, null},
                                  new Object[] {1L, "run-mysql", "lw-dt"})),
                          mysqlPos(103),
                          TX_TIME),
                      new MySqlBinlogMessage.UpdateRows(
                          7L,
                          List.of(
                              new MySqlBinlogMessage.RowChange(
                                  new Object[] {binlogColliding, binlogColliding, "stale-dt"},
                                  new Object[] {binlogColliding, binlogUpdated, "live-dt"})),
                          mysqlPos(104),
                          TX_TIME),
                      new MySqlBinlogMessage.UpdateRows(
                          99L,
                          List.of(
                              new MySqlBinlogMessage.RowChange(
                                  new Object[] {1L, "run-mysql", "lw-dt"},
                                  new Object[] {1L, "run-mysql", "hw-dt"})),
                          mysqlPos(105),
                          TX_TIME),
                      new MySqlBinlogMessage.Commit("xid-dt", mysqlPos(106), TX_TIME)));

          ReconciliationResult reconciled =
              new WindowReconciler(NoopTap.INSTANCE)
                  .reconcile(
                      chunk,
                      new WatermarkWindow(new WatermarkToken("lw-dt"), new WatermarkToken("hw-dt")),
                      logEvents,
                      "run-mysql");

          assertThat(reconciled.emittedEvents()).hasSize(2);
          assertThat(reconciled.emittedEvents().get(0).captureOrigin()).isEqualTo(CaptureOrigin.LOG);
          assertThat(reconciled.emittedEvents().get(0).primaryKey().get("event_dt"))
              .isEqualTo(collidingDt);
          assertThat(reconciled.emittedEvents().get(0).afterRow().get("updated_dt"))
              .isEqualTo(updatedDt);
          assertThat(reconciled.emittedEvents().get(1).captureOrigin())
              .isEqualTo(CaptureOrigin.SELECT);
          assertThat(reconciled.emittedEvents().get(1).primaryKey().get("event_dt"))
              .isEqualTo(survivingDt);

          SinkCapture capture =
              applyToSink(
                  JdbcApplyTargetDialect.MYSQL,
                  tableId,
                  List.of(
                      targetCol("event_dt", "datetime(3)", NeutralColumnType.TIMESTAMP, true, 1, false, null, "datetime", null),
                      targetCol("updated_dt", "datetime(3)", NeutralColumnType.TIMESTAMP, false, 0, false, null, "datetime", null),
                      targetCol("label", "varchar(64)", NeutralColumnType.STRING, false, 0, false, null, "varchar", null)),
                  reconciled.emittedEvents());
          verify(capture.statements.getFirst()).setObject(1, collidingDt);
          verify(capture.statements.getFirst()).setObject(2, updatedDt);
        });
  }

  @Test
  void mysqlTimestampPkUsesUtcCalendarBindingAndReconcilesWithBinlogUnderNonUtcZone()
      throws Exception {
    withJvmTimeZone(
        "Europe/Berlin",
        () -> {
          TableId tableId = new TableId("mysql-src", "appdb", "ts_pk_items");
          TableSchema schema =
              TableSchema.create(
                  tableId,
                  List.of(
                      new ColumnDefinition(
                          "ts_pk", "timestamp(6)", NeutralColumnType.TIMESTAMP, true, false),
                      new ColumnDefinition(
                          "label", "varchar(64)", NeutralColumnType.STRING, false, false)),
                  TX_TIME);

          Instant startAfter = Instant.parse("2026-04-18T10:00:00Z");
          Instant rowInstant = Instant.parse("2026-04-18T12:00:00.123000Z");

          Connection mysqlConn = mock(Connection.class);
          PreparedStatement stmt = mock(PreparedStatement.class);
          ResultSet rs = mock(ResultSet.class);
          String chunkSql = MySqlSql.tableChunkReadSql(schema, true, false);
          when(mysqlConn.prepareStatement(chunkSql)).thenReturn(stmt);
          when(stmt.executeQuery()).thenReturn(rs);
          when(rs.next()).thenReturn(true, false);
          when(rs.getTimestamp(eq(1), any(Calendar.class)))
              .thenReturn(Timestamp.from(rowInstant));
          when(rs.getObject(2)).thenReturn("stale-ts");

          Chunk chunk =
              new JdbcMySqlChunkReader()
                  .nextTableChunk(
                      mysqlConn,
                      "job-mysql-ts",
                      schema,
                      schema.primaryKeyTupleFromLiteral(startAfter.toString()),
                      null,
                      10)
                  .orElseThrow();

          // Verify keyset startAfter was bound with an explicit UTC Calendar (not bare setObject).
          ArgumentCaptor<Calendar> calCaptor = ArgumentCaptor.forClass(Calendar.class);
          verify(stmt).setTimestamp(eq(1), eq(Timestamp.from(startAfter)), calCaptor.capture());
          assertThat(calCaptor.getValue().getTimeZone().getID()).isEqualTo("UTC");
          assertThat(chunk.rows().getFirst().get("ts_pk")).isEqualTo(rowInstant);

          List<ChangeEvent> logEvents =
              decodeMySqlTransactions(
                  List.of(schema),
                  List.of(
                      new MySqlBinlogMessage.TableMap(
                          99L, "dblog_meta", "watermarks", mysqlPos(200), TX_TIME),
                      new MySqlBinlogMessage.TableMap(
                          8L, "appdb", "ts_pk_items", mysqlPos(201), TX_TIME),
                      new MySqlBinlogMessage.Gtid("uuid:ts-1", mysqlPos(202), TX_TIME),
                      new MySqlBinlogMessage.UpdateRows(
                          99L,
                          List.of(
                              new MySqlBinlogMessage.RowChange(
                                  new Object[] {1L, null, null},
                                  new Object[] {1L, "run-mysql", "lw-ts"})),
                          mysqlPos(203),
                          TX_TIME),
                      new MySqlBinlogMessage.DeleteRows(
                          8L,
                          // The live client decodes with DATE_AND_TIME_AS_LONG_MICRO, so a
                          // TIMESTAMP column arrives as epoch microseconds.
                          List.<Object[]>of(
                              new Object[] {
                                ChronoUnit.MICROS.between(Instant.EPOCH, rowInstant), "stale-ts"
                              }),
                          mysqlPos(204),
                          TX_TIME),
                      new MySqlBinlogMessage.UpdateRows(
                          99L,
                          List.of(
                              new MySqlBinlogMessage.RowChange(
                                  new Object[] {1L, "run-mysql", "lw-ts"},
                                  new Object[] {1L, "run-mysql", "hw-ts"})),
                          mysqlPos(205),
                          TX_TIME),
                      new MySqlBinlogMessage.Commit("xid-ts", mysqlPos(206), TX_TIME)));

          ReconciliationResult reconciled =
              new WindowReconciler(NoopTap.INSTANCE)
                  .reconcile(
                      chunk,
                      new WatermarkWindow(new WatermarkToken("lw-ts"), new WatermarkToken("hw-ts")),
                      logEvents,
                      "run-mysql");

          assertThat(reconciled.emittedEvents()).singleElement().satisfies(event -> {
            assertThat(event.operationType()).isEqualTo(OperationType.DELETE);
            assertThat(event.primaryKey().get("ts_pk")).isEqualTo(rowInstant);
          });
        });
  }

  @Test
  void mysqlBit16BigEndianFixedWidthParityAndPkCollisionSuppression() throws Exception {
    TableId tableId = new TableId("mysql-src", "appdb", "bit_items");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition("mask_pk", "bit(16)", NeutralColumnType.BINARY, true, false),
                new ColumnDefinition("flags", "bit(16)", NeutralColumnType.BINARY, false, false),
                new ColumnDefinition("label", "varchar(64)", NeutralColumnType.STRING, false, false)),
            TX_TIME);

    // Three boundary BIT(16) values: 0x0200 (multi-byte endian test), 0x0001 (leading zero pad), 0x0000 (all zeros).
    byte[] hex0200 = new byte[] {0x02, 0x00};
    byte[] hex0001 = new byte[] {0x00, 0x01};
    byte[] hex0000 = new byte[] {0x00, 0x00};

    Connection mysqlConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(mysqlConn.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, true, false);
    when(rs.getObject(1)).thenReturn(hex0200, hex0001, hex0000);
    when(rs.getObject(2)).thenReturn(hex0200, hex0001, hex0000);
    when(rs.getObject(3)).thenReturn("stale-0200", "surviving-0001", "surviving-0000");

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(mysqlConn, "job-mysql-bit", schema, null, null, 10)
            .orElseThrow();

    // Binlog BitSet (bit 0 = LSB): 0x0200 => bit 9 set; 0x0001 => bit 0 set; 0x0000 => empty.
    BitSet bitSet0200 = new BitSet();
    bitSet0200.set(9);
    BitSet bitSet0001 = new BitSet();
    bitSet0001.set(0);
    BitSet bitSet0000 = new BitSet();

    List<ChangeEvent> logEvents =
        decodeMySqlTransactions(
            List.of(schema),
            List.of(
                new MySqlBinlogMessage.TableMap(
                    99L, "dblog_meta", "watermarks", mysqlPos(300), TX_TIME),
                new MySqlBinlogMessage.TableMap(
                    9L, "appdb", "bit_items", mysqlPos(301), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:bit-1", mysqlPos(302), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null},
                            new Object[] {1L, "run-mysql", "lw-bit"})),
                    mysqlPos(303),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    9L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {bitSet0200, bitSet0200, "stale-0200"},
                            new Object[] {bitSet0200, bitSet0001, "live-0200-to-0001"})),
                    mysqlPos(304),
                    TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    9L,
                    List.<Object[]>of(new Object[] {new byte[] {0x04, 0x00}, bitSet0000, "live-zero-flags"}),
                    mysqlPos(305),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, "run-mysql", "lw-bit"},
                            new Object[] {1L, "run-mysql", "hw-bit"})),
                    mysqlPos(306),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-bit", mysqlPos(307), TX_TIME)));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-bit"), new WatermarkToken("hw-bit")),
                logEvents,
                "run-mysql");

    // 0x0200 evicted by LOG UPDATE; 0x0400 LOG INSERT; 0x0001 and 0x0000 survive SELECT.
    assertThat(reconciled.emittedEvents()).hasSize(4);
    assertThat((byte[]) reconciled.emittedEvents().get(0).primaryKey().get("mask_pk"))
        .containsExactly(0x02, 0x00);
    assertThat((byte[]) reconciled.emittedEvents().get(0).afterRow().get("flags"))
        .containsExactly(0x00, 0x01);
    assertThat((byte[]) reconciled.emittedEvents().get(1).afterRow().get("flags"))
        .containsExactly(0x00, 0x00);
    assertThat((byte[]) reconciled.emittedEvents().get(2).primaryKey().get("mask_pk"))
        .containsExactly(0x00, 0x01);
    assertThat((byte[]) reconciled.emittedEvents().get(3).primaryKey().get("mask_pk"))
        .containsExactly(0x00, 0x00);

    SinkCapture capture =
        applyToSink(
            JdbcApplyTargetDialect.POSTGRES,
            tableId,
            List.of(
                targetCol("mask_pk", "bytea", NeutralColumnType.BINARY, true, 1, false, "pg_catalog", "bytea", "b"),
                targetCol("flags", "bytea", NeutralColumnType.BINARY, false, 0, false, "pg_catalog", "bytea", "b"),
                targetCol("label", "text", NeutralColumnType.STRING, false, 0, false, "pg_catalog", "text", "b")),
            reconciled.emittedEvents());
    verify(capture.statements.getFirst()).setBytes(1, hex0200);
    verify(capture.statements.getFirst(), times(2)).setBytes(2, hex0001);
    verify(capture.statements.getFirst(), times(2)).setBytes(2, hex0000);
  }

  @Test
  void mysqlTinyint10AndBit10AreNotMisclassifiedAsBooleanAndReconcileCleanly() throws Exception {
    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(10)"))
        .isEqualTo(NeutralColumnType.INTEGER);
    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(1)"))
        .isEqualTo(NeutralColumnType.BOOLEAN);
    assertThat(MySqlDialect.INSTANCE.neutralType("bit", "bit(10)"))
        .isEqualTo(NeutralColumnType.BINARY);
    assertThat(MySqlDialect.INSTANCE.neutralType("bit", "bit(1)"))
        .isEqualTo(NeutralColumnType.BOOLEAN);

    TableId tableId = new TableId("mysql-src", "appdb", "width_items");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition(
                    "code",
                    MySqlDialect.INSTANCE.canonicalSourceType("tinyint", "tinyint(10)"),
                    MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(10)"),
                    true,
                    false),
                new ColumnDefinition(
                    "bits",
                    MySqlDialect.INSTANCE.canonicalSourceType("bit", "bit(10)"),
                    MySqlDialect.INSTANCE.neutralType("bit", "bit(10)"),
                    false,
                    false)),
            TX_TIME);

    byte[] tenBitBytes = new byte[] {0x02, 0x05}; // 0b10_0000_0101 = 517
    Connection mysqlConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(mysqlConn.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, false);
    when(rs.getObject(1)).thenReturn((byte) 42);
    when(rs.getObject(2)).thenReturn(tenBitBytes);

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(mysqlConn, "job-mysql-width", schema, null, null, 10)
            .orElseThrow();
    assertThat(chunk.rows().getFirst().get("code")).isEqualTo(42L);
    assertThat((byte[]) chunk.rows().getFirst().get("bits")).containsExactly(0x02, 0x05);

    BitSet tenBitSet = new BitSet();
    tenBitSet.set(0);
    tenBitSet.set(2);
    tenBitSet.set(9); // 0x0205
    List<ChangeEvent> logEvents =
        decodeMySqlTransactions(
            List.of(schema),
            List.of(
                new MySqlBinlogMessage.TableMap(
                    99L, "dblog_meta", "watermarks", mysqlPos(400), TX_TIME),
                new MySqlBinlogMessage.TableMap(
                    10L, "appdb", "width_items", mysqlPos(401), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:width-1", mysqlPos(402), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null},
                            new Object[] {1L, "run-mysql", "lw-w"})),
                    mysqlPos(403),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    10L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {(byte) 42, tenBitSet},
                            new Object[] {(byte) 42, tenBitSet})),
                    mysqlPos(404),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, "run-mysql", "lw-w"},
                            new Object[] {1L, "run-mysql", "hw-w"})),
                    mysqlPos(405),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-w", mysqlPos(406), TX_TIME)));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-w"), new WatermarkToken("hw-w")),
                logEvents,
                "run-mysql");

    assertThat(reconciled.emittedEvents()).singleElement().satisfies(event -> {
      assertThat(event.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
      assertThat(event.primaryKey().get("code")).isEqualTo(42L);
      assertThat((byte[]) event.afterRow().get("bits")).containsExactly(0x02, 0x05);
    });
  }

  @Test
  void mysqlIntUnsignedAndBigintUnsignedMaxReconcileAcrossSelectBinlogAndTargetSink()
      throws Exception {
    TableId tableId = new TableId("mysql-src", "appdb", "unsigned_items");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition(
                    "big_u",
                    MySqlDialect.INSTANCE.canonicalSourceType("bigint", "bigint unsigned"),
                    NeutralColumnType.INTEGER,
                    true,
                    false),
                new ColumnDefinition(
                    "int_u",
                    MySqlDialect.INSTANCE.canonicalSourceType("int", "int unsigned"),
                    NeutralColumnType.INTEGER,
                    false,
                    false),
                new ColumnDefinition("label", "varchar(64)", NeutralColumnType.STRING, false, false)),
            TX_TIME);

    BigInteger bigintUnsignedMax = new BigInteger("18446744073709551615");
    long intUnsignedHigh = 3_000_000_000L;

    Connection mysqlConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(mysqlConn.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, false);
    when(rs.getObject(1)).thenReturn(bigintUnsignedMax);
    when(rs.getObject(2)).thenReturn(intUnsignedHigh);
    when(rs.getObject(3)).thenReturn("stale-unsigned");

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(mysqlConn, "job-mysql-u", schema, null, null, 10)
            .orElseThrow();
    assertThat(chunk.rows().getFirst().get("big_u")).isEqualTo(bigintUnsignedMax);
    assertThat(chunk.rows().getFirst().get("int_u")).isEqualTo(intUnsignedHigh);

    // TableMap marks both numeric columns unsigned (bit 0 and bit 1 set) and binlog sends
    // raw signed twos-complement -1L (for 2^64-1) and (int) 3_000_000_000L (-1294967296).
    BitSet signedness = new BitSet();
    signedness.set(0);
    signedness.set(1);
    byte[] colTypes =
        new byte[] {
          (byte) ColumnType.LONGLONG.getCode(),
          (byte) ColumnType.LONG.getCode(),
          (byte) ColumnType.VARCHAR.getCode()
        };

    List<ChangeEvent> logEvents =
        decodeMySqlTransactions(
            List.of(schema),
            List.of(
                new MySqlBinlogMessage.TableMap(
                    99L, "dblog_meta", "watermarks", mysqlPos(500), TX_TIME),
                new MySqlBinlogMessage.TableMap(
                    11L,
                    "appdb",
                    "unsigned_items",
                    colTypes,
                    new int[3],
                    new BitSet(),
                    List.of("big_u", "int_u", "label"),
                    List.of(0),
                    signedness,
                    List.of(),
                    mysqlPos(501),
                    TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:u-1", mysqlPos(502), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null},
                            new Object[] {1L, "run-mysql", "lw-u"})),
                    mysqlPos(503),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    11L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {-1L, (int) intUnsignedHigh, "stale-unsigned"},
                            new Object[] {-1L, (int) 4_000_000_000L, "live-unsigned"})),
                    mysqlPos(504),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, "run-mysql", "lw-u"},
                            new Object[] {1L, "run-mysql", "hw-u"})),
                    mysqlPos(505),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-u", mysqlPos(506), TX_TIME)));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-u"), new WatermarkToken("hw-u")),
                logEvents,
                "run-mysql");

    assertThat(reconciled.emittedEvents()).singleElement().satisfies(event -> {
      assertThat(event.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
      assertThat(event.primaryKey().get("big_u")).isEqualTo(bigintUnsignedMax);
      assertThat(event.afterRow().get("int_u")).isEqualTo(4_000_000_000L);
      assertThat(event.afterRow().get("label")).isEqualTo("live-unsigned");
    });

    SinkCapture capture =
        applyToSink(
            JdbcApplyTargetDialect.POSTGRES,
            tableId,
            List.of(
                targetCol("big_u", "numeric(20,0)", NeutralColumnType.DECIMAL, true, 1, false, "pg_catalog", "numeric", "b"),
                targetCol("int_u", "bigint", NeutralColumnType.INTEGER, false, 0, false, "pg_catalog", "int8", "b"),
                targetCol("label", "text", NeutralColumnType.STRING, false, 0, false, "pg_catalog", "text", "b")),
            reconciled.emittedEvents());
    verify(capture.statements.getFirst()).setBigDecimal(1, new BigDecimal(bigintUnsignedMax));
    verify(capture.statements.getFirst()).setLong(2, 4_000_000_000L);
  }

  @Test
  void mysqlEnumAndSetPkAndNonPkReconcileAcrossSelectBinlogAndTargetSink() throws Exception {
    TableId tableId = new TableId("mysql-src", "appdb", "enum_set_items");
    TableSchema schema =
        TableSchema.create(
            tableId,
            List.of(
                new ColumnDefinition(
                    "status",
                    MySqlDialect.INSTANCE.canonicalSourceType(
                        "enum", "enum('active','pending','closed')"),
                    NeutralColumnType.ENUM_STRING,
                    true,
                    false),
                new ColumnDefinition(
                    "tags",
                    MySqlDialect.INSTANCE.canonicalSourceType(
                        "set", "set('alpha','beta','gamma')"),
                    NeutralColumnType.ENUM_STRING,
                    false,
                    false),
                new ColumnDefinition("label", "varchar(64)", NeutralColumnType.STRING, false, false)),
            TX_TIME);

    Connection mysqlConn = mock(Connection.class);
    PreparedStatement stmt = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(mysqlConn.prepareStatement(MySqlSql.tableChunkReadSql(schema, false, false)))
        .thenReturn(stmt);
    when(stmt.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, false);
    when(rs.getObject(1)).thenReturn("pending", "active");
    when(rs.getObject(2)).thenReturn("alpha,gamma", "beta");
    when(rs.getObject(3)).thenReturn("stale-pending", "surviving-active");

    Chunk chunk =
        new JdbcMySqlChunkReader()
            .nextTableChunk(mysqlConn, "job-mysql-enum-set", schema, null, null, 10)
            .orElseThrow();

    // Binlog emits ENUM as 1-based ordinal (2 -> "pending") and SET as bitmask (5L -> "alpha,gamma",
    // 6L -> "beta,gamma"). Using TableMap without explicit enum/set metadata exercises schema
    // fallback too; also verified with explicit TableMap metadata below.
    byte[] colTypes =
        new byte[] {
          (byte) ColumnType.ENUM.getCode(),
          (byte) ColumnType.SET.getCode(),
          (byte) ColumnType.VARCHAR.getCode()
        };
    List<ChangeEvent> logEvents =
        decodeMySqlTransactions(
            List.of(schema),
            List.of(
                new MySqlBinlogMessage.TableMap(
                    99L, "dblog_meta", "watermarks", mysqlPos(600), TX_TIME),
                new MySqlBinlogMessage.TableMap(
                    12L,
                    "appdb",
                    "enum_set_items",
                    colTypes,
                    new int[3],
                    new BitSet(),
                    List.of("status", "tags", "label"),
                    List.of(0),
                    null,
                    List.<String[]>of(new String[] {"active", "pending", "closed"}),
                    mysqlPos(601),
                    TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:es-1", mysqlPos(602), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null},
                            new Object[] {1L, "run-mysql", "lw-es"})),
                    mysqlPos(603),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    12L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {2, 5L, "stale-pending"},
                            new Object[] {2, 6L, "live-pending"})),
                    mysqlPos(604),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, "run-mysql", "lw-es"},
                            new Object[] {1L, "run-mysql", "hw-es"})),
                    mysqlPos(605),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-es", mysqlPos(606), TX_TIME)));

    ReconciliationResult reconciled =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                new WatermarkWindow(new WatermarkToken("lw-es"), new WatermarkToken("hw-es")),
                logEvents,
                "run-mysql");

    assertThat(reconciled.emittedEvents()).hasSize(2);
    assertThat(reconciled.emittedEvents().get(0).captureOrigin()).isEqualTo(CaptureOrigin.LOG);
    assertThat(reconciled.emittedEvents().get(0).primaryKey().get("status")).isEqualTo("pending");
    assertThat(reconciled.emittedEvents().get(0).afterRow().get("tags")).isEqualTo("beta,gamma");
    assertThat(reconciled.emittedEvents().get(0).afterRow().get("label")).isEqualTo("live-pending");
    assertThat(reconciled.emittedEvents().get(1).captureOrigin()).isEqualTo(CaptureOrigin.SELECT);
    assertThat(reconciled.emittedEvents().get(1).primaryKey().get("status")).isEqualTo("active");
    assertThat(reconciled.emittedEvents().get(1).afterRow().get("tags")).isEqualTo("beta");

    SinkCapture capture =
        applyToSink(
            JdbcApplyTargetDialect.POSTGRES,
            tableId,
            List.of(
                targetCol("status", "text", NeutralColumnType.STRING, true, 1, false, "pg_catalog", "text", "b"),
                targetCol("tags", "text", NeutralColumnType.STRING, false, 0, false, "pg_catalog", "text", "b"),
                targetCol("label", "text", NeutralColumnType.STRING, false, 0, false, "pg_catalog", "text", "b")),
            reconciled.emittedEvents());
    verify(capture.statements.getFirst()).setString(1, "pending");
    verify(capture.statements.getFirst()).setString(2, "beta,gamma");
    verify(capture.statements.getFirst()).setString(1, "active");
    verify(capture.statements.getFirst()).setString(2, "beta");
  }

  // ---------------------------------------------------------------------------
  // Helpers: pgoutput & binlog stream decoding + JdbcApplyChangeEventSink seam
  // ---------------------------------------------------------------------------

  private List<ChangeEvent> decodePgoutputTransactions(
      String stateName,
      List<TableSchema> schemas,
      List<byte[]> wireFrames,
      List<PostgresLsn> receiveLsns)
      throws Exception {
    StubPgStream stream = new StubPgStream(wireFrames, receiveLsns);
    List<ChangeEvent> events = new ArrayList<>();
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve(stateName))) {
      PostgresTransactionStreamingSession session =
          new PostgresTransactionStreamingSession(
              "appdb",
              "run-pg",
              "stream-pg",
              "postgres-source",
              schemas,
              stream,
              new PostgresSourceCheckpointStore(stateStore));
      while (true) {
        Optional<PostgresPgoutputTransaction> tx = session.readPendingTransaction();
        if (tx.isEmpty()) {
          break;
        }
        events.addAll(tx.orElseThrow().events());
      }
    }
    return events;
  }

  private static List<ChangeEvent> decodeMySqlTransactions(
      List<TableSchema> schemas, List<MySqlBinlogMessage> messages) throws Exception {
    Deque<MySqlBinlogMessage> deque = new ArrayDeque<>(messages);
    MySqlBinlogStream stream =
        new MySqlBinlogStream() {
          @Override
          public Optional<MySqlBinlogMessage> readMessage() {
            return Optional.ofNullable(deque.pollFirst());
          }

          @Override
          public void close() {}
        };
    MySqlBinlogSession session =
        new MySqlBinlogSession("run-mysql", "stream-mysql", "mysql-src", schemas, stream);
    List<ChangeEvent> events = new ArrayList<>();
    while (true) {
      Optional<MySqlBinlogTransaction> tx = session.readPendingTransaction();
      if (tx.isEmpty()) {
        break;
      }
      events.addAll(tx.orElseThrow().events());
    }
    return events;
  }

  private static MySqlSourcePosition mysqlPos(long offset) {
    return new MySqlSourcePosition("mysql-bin.000001", offset, null);
  }

  private static void withJvmTimeZone(String zoneId, ThrowingAction action) throws Exception {
    TimeZone original = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone(zoneId));
    try {
      action.run();
    } finally {
      TimeZone.setDefault(original);
    }
  }

  @FunctionalInterface
  private interface ThrowingAction {
    void run() throws Exception;
  }

  private record TargetColSpec(
      String name,
      String sourceType,
      NeutralColumnType neutralType,
      boolean primaryKey,
      int primaryKeyOrdinal,
      boolean nullable,
      String typeSchema,
      String typeName,
      String typeKind) {}

  private static TargetColSpec targetCol(
      String name,
      String sourceType,
      NeutralColumnType neutralType,
      boolean primaryKey,
      int primaryKeyOrdinal,
      boolean nullable,
      String typeSchema,
      String typeName,
      String typeKind) {
    return new TargetColSpec(
        name, sourceType, neutralType, primaryKey, primaryKeyOrdinal, nullable, typeSchema, typeName, typeKind);
  }

  private record SinkCapture(List<String> sqls, List<PreparedStatement> statements) {}

  private static SinkCapture applyToSink(
      JdbcApplyTargetDialect dialect,
      TableId tableId,
      List<TargetColSpec> columns,
      List<ChangeEvent> events)
      throws Exception {
    Connection connection = mock(Connection.class);
    DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.supportsBatchUpdates()).thenReturn(true);
    when(connection.getAutoCommit()).thenReturn(true);

    List<String> capturedSqls = new ArrayList<>();
    List<PreparedStatement> capturedStatements = new ArrayList<>();
    when(connection.prepareStatement(anyString()))
        .thenAnswer(
            invocation -> {
              String sql = invocation.getArgument(0);
              capturedSqls.add(sql);
              PreparedStatement ps = mock(PreparedStatement.class);
              when(ps.getConnection()).thenReturn(connection);
              when(ps.executeBatch()).thenReturn(new int[] {1});
              capturedStatements.add(ps);
              return ps;
            });

    try (JdbcApplyChangeEventSink sink =
        createTestableJdbcApplySink(dialect, connection, tableId, columns)) {
      sink.appendEvents(events);
    }
    return new SinkCapture(capturedSqls, capturedStatements);
  }

  /**
   * Instantiates the real {@link JdbcApplyChangeEventSink} via its package-private test seam so
   * cross-origin tests in {@code core.reconcile} execute the exact production SQL planner,
   * PK batch deduplicator, and JDBC parameter binder without requiring a Docker daemon.
   */
  private static JdbcApplyChangeEventSink createTestableJdbcApplySink(
      JdbcApplyTargetDialect dialect,
      Connection connection,
      TableId tableId,
      List<TargetColSpec> columns)
      throws Exception {
    Class<?> sqlConnSourceClass =
        Class.forName(
            "io.github.aandreakis.dblog.sink.jdbc.JdbcApplyChangeEventSink$SqlConnectionSource");
    Class<?> schemaLookupClass =
        Class.forName(
            "io.github.aandreakis.dblog.sink.jdbc.JdbcApplyChangeEventSink$TargetSchemaLookup");
    Class<?> tableMetaClass =
        Class.forName(
            "io.github.aandreakis.dblog.sink.jdbc.JdbcApplyTargetSchemaInspector$TargetTableMetadata");
    Class<?> colMetaClass =
        Class.forName(
            "io.github.aandreakis.dblog.sink.jdbc.JdbcApplyTargetSchemaInspector$TargetColumnMetadata");

    Constructor<?> colCtor =
        colMetaClass.getDeclaredConstructor(
            String.class,
            String.class,
            NeutralColumnType.class,
            boolean.class,
            int.class,
            boolean.class,
            String.class,
            String.class,
            String.class);
    colCtor.setAccessible(true);
    List<Object> colInstances = new ArrayList<>(columns.size());
    for (TargetColSpec spec : columns) {
      colInstances.add(
          colCtor.newInstance(
              spec.name(),
              spec.sourceType(),
              spec.neutralType(),
              spec.primaryKey(),
              spec.primaryKeyOrdinal(),
              spec.nullable(),
              spec.typeSchema(),
              spec.typeName(),
              spec.typeKind()));
    }

    Constructor<?> tableCtor =
        tableMetaClass.getDeclaredConstructor(TableId.class, List.class, boolean.class);
    tableCtor.setAccessible(true);
    Object tableMetadata =
        tableCtor.newInstance(tableId, colInstances, dialect == JdbcApplyTargetDialect.POSTGRES);

    Object connSource =
        Proxy.newProxyInstance(
            sqlConnSourceClass.getClassLoader(),
            new Class<?>[] {sqlConnSourceClass},
            (proxy, method, args) -> {
              if ("open".equals(method.getName())) {
                return connection;
              }
              return null;
            });
    Object schemaLookup =
        Proxy.newProxyInstance(
            schemaLookupClass.getClassLoader(),
            new Class<?>[] {schemaLookupClass},
            (proxy, method, args) -> Optional.of(tableMetadata));

    Constructor<JdbcApplyChangeEventSink> sinkCtor =
        JdbcApplyChangeEventSink.class.getDeclaredConstructor(
            JdbcApplyTargetDialect.class,
            String.class,
            String.class,
            sqlConnSourceClass,
            TargetTableResolver.class,
            schemaLookupClass);
    sinkCtor.setAccessible(true);
    return sinkCtor.newInstance(
        dialect,
        "org.h2.Driver",
        "jdbc:h2:mem:cross-origin-sink",
        connSource,
        TargetTableResolver.identity(),
        schemaLookup);
  }

  // ---- pgoutput binary frame encoders ----

  private record PgColSpec(String name, boolean key, int typeOid) {}

  private static PgColSpec pgCol(String name, boolean key, int typeOid) {
    return new PgColSpec(name, key, typeOid);
  }

  private static String[] pgTuple(String... values) {
    return values;
  }

  private static byte[] pgWatermarkRelation(int relationId) throws Exception {
    return pgRelation(
        relationId,
        "dblog_meta",
        "watermarks",
        'd',
        pgCol("id", true, 20),
        pgCol("run_id", false, 25),
        pgCol("token", false, 25));
  }

  private static byte[] pgRelation(
      int relationId, String namespace, String tableName, char replicaIdentity, PgColSpec... cols)
      throws Exception {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(buffer)) {
      out.writeByte('R');
      out.writeInt(relationId);
      writeCString(out, namespace);
      writeCString(out, tableName);
      out.writeByte(replicaIdentity);
      out.writeShort(cols.length);
      for (PgColSpec col : cols) {
        out.writeByte(col.key() ? 1 : 0);
        writeCString(out, col.name());
        out.writeInt(col.typeOid());
        out.writeInt(-1);
      }
    }
    return buffer.toByteArray();
  }

  private static byte[] pgBegin(String finalLsn, int xid) throws Exception {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(buffer)) {
      out.writeByte('B');
      out.writeLong(PostgresLsn.parse(finalLsn).asLong());
      out.writeLong(ChronoUnit.MICROS.between(PG_EPOCH, TX_TIME));
      out.writeInt(xid);
    }
    return buffer.toByteArray();
  }

  private static byte[] pgCommit(String commitLsn, String endLsn) throws Exception {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(buffer)) {
      out.writeByte('C');
      out.writeByte(0);
      out.writeLong(PostgresLsn.parse(commitLsn).asLong());
      out.writeLong(PostgresLsn.parse(endLsn).asLong());
      out.writeLong(ChronoUnit.MICROS.between(PG_EPOCH, TX_TIME));
    }
    return buffer.toByteArray();
  }

  private static byte[] pgInsert(int relationId, String[] newValues) throws Exception {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(buffer)) {
      out.writeByte('I');
      out.writeInt(relationId);
      out.writeByte('N');
      writePgTuple(out, newValues);
    }
    return buffer.toByteArray();
  }

  private static byte[] pgUpdate(int relationId, String[] oldValues, String[] newValues)
      throws Exception {
    return pgUpdateWithMarkers(relationId, oldValues, newValues);
  }

  private static byte[] pgUpdateWithMarkers(int relationId, String[] oldValues, String[] newValues)
      throws Exception {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(buffer)) {
      out.writeByte('U');
      out.writeInt(relationId);
      out.writeByte('O');
      writePgTuple(out, oldValues);
      out.writeByte('N');
      writePgTuple(out, newValues);
    }
    return buffer.toByteArray();
  }

  private static byte[] pgDelete(int relationId, String[] oldValues) throws Exception {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(buffer)) {
      out.writeByte('D');
      out.writeInt(relationId);
      out.writeByte('O');
      writePgTuple(out, oldValues);
    }
    return buffer.toByteArray();
  }

  private static void writePgTuple(DataOutputStream out, String[] values) throws Exception {
    out.writeShort(values.length);
    for (String value : values) {
      if (value == UNCHANGED_TOAST) {
        out.writeByte('u');
        continue;
      }
      if (value == null) {
        out.writeByte('n');
        continue;
      }
      out.writeByte('t');
      byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
      out.writeInt(bytes.length);
      out.write(bytes);
    }
  }

  private static void writeCString(DataOutputStream out, String text) throws Exception {
    out.write(text.getBytes(StandardCharsets.UTF_8));
    out.writeByte(0);
  }

  private static final class StubPgStream implements PostgresPgoutputStream {
    private final Deque<byte[]> messages;
    private final List<PostgresLsn> receiveLsns;
    private int index;
    private PostgresLsn currentLsn;

    private StubPgStream(List<byte[]> messages, List<PostgresLsn> receiveLsns) {
      this.messages = new ArrayDeque<>(messages);
      this.receiveLsns = new ArrayList<>(receiveLsns);
    }

    @Override
    public Optional<ByteBuffer> readPending() {
      byte[] msg = messages.pollFirst();
      currentLsn = index < receiveLsns.size() ? receiveLsns.get(index++) : null;
      return msg == null ? Optional.empty() : Optional.of(ByteBuffer.wrap(msg));
    }

    @Override
    public Optional<PostgresLsn> lastReceiveLsn() {
      return Optional.ofNullable(currentLsn);
    }

    @Override
    public void setAppliedLsn(PostgresLsn lsn) {}

    @Override
    public void setFlushedLsn(PostgresLsn lsn) {}

    @Override
    public void forceUpdateStatus() {}

    @Override
    public void close() {}
  }
}
