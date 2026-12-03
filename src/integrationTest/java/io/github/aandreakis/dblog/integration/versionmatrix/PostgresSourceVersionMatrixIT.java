package io.github.aandreakis.dblog.integration.versionmatrix;

import static io.github.aandreakis.dblog.testsupport.DockerAvailabilityGate.assumeDockerIsAvailable;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.OpenedSourceRuntime;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.SourceAdapter;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceConnections;
import io.github.aandreakis.dblog.adapter.api.SourceDialect;
import io.github.aandreakis.dblog.adapter.api.SourcePreflight;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceAdapter;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestState;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.runtime.bootstrap.DbLogApplication;
import io.github.aandreakis.dblog.state.api.RuntimeStateStore;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.tap.Tap;
import io.github.aandreakis.dblog.testsupport.LivePostgresTestContainers;
import io.github.aandreakis.dblog.testsupport.PostgresTestUserGrants;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Per-PostgreSQL-version compatibility check that drives the full DBLog process against each
 * supported server version. Mirrors {@link MySqlSourceVersionMatrixIT} but for PostgreSQL: a
 * multi-type {@code widgets} table covering every {@code NeutralColumnType} the Postgres adapter
 * recognises (boolean, integer, float, decimal, string, enum_string, binary, uuid, xml, date,
 * time, timestamp, json), plus a small {@code things} companion exercised by the ALL_TABLES dump.
 *
 * <p>The typed sink's H2 file is shared across every Postgres version in this class — proving
 * the sink schema built from one version remains usable, with the same DDL, by every other
 * version.
 */
@Tag("integration-version-matrix")
class PostgresSourceVersionMatrixIT {
  private static final String SINK_FILE_NAME = "postgres-shared-sink";
  private static final String SOURCE_ID = "postgres-source";
  private static final String DATABASE_NAME = "appdb";
  private static final String SCHEMA_NAME = "public";
  private static final String RUNTIME_USERNAME = PostgresTestUserGrants.RUNTIME_USERNAME;
  private static final String RUNTIME_PASSWORD = PostgresTestUserGrants.RUNTIME_PASSWORD;
  private static final TableId WIDGETS = new TableId(DATABASE_NAME, SCHEMA_NAME, "widgets");
  private static final TableId THINGS = new TableId(DATABASE_NAME, SCHEMA_NAME, "things");

  private static VersionMatrixHarness harness;

  @BeforeAll
  static void initHarness() throws Exception {
    harness = VersionMatrixHarness.forVendor(PostgresSourceVersionMatrixIT.class, SINK_FILE_NAME);
  }

  @AfterAll
  static void releaseHarness() {
    harness = null;
  }

  @TestFactory
  Collection<DynamicTest> drivesFullPipelineAcrossVerifiedPostgresVersions() {
    assumeDockerIsAvailable();
    return VersionMatrixImages.readPostgresImages().stream()
        .map(image -> DynamicTest.dynamicTest(image, () -> verifyPostgresImage(image)))
        .toList();
  }

  private static void verifyPostgresImage(String image) throws Exception {
    String label = VersionMatrixImages.imageLabel(image);
    try (PostgreSQLContainer postgres = newPostgresContainer(DockerImageName.parse(image))) {
      postgres.start();
      initializeSource(postgres);

      try (FullProcessDbLogLauncher launcher =
          FullProcessDbLogLauncher.launch(
              buildProperties(postgres, label), harness.logFileFor(label))) {
        harness.runDumpAndStreamingSequence(
            launcher,
            WIDGETS,
            List.of("1", "2"),
            () -> insertStreamingRow(postgres));
        harness.awaitHeartbeatPopulated(
            () -> DriverManager.getConnection(
                postgres.getJdbcUrl(), RUNTIME_USERNAME, RUNTIME_PASSWORD),
            MatrixTimeouts.HEARTBEAT_POPULATED);
      }

      assertSinkRowsForVersion(image);
      harness.assertSinkSchemaStableAcrossVersions();
      verifyCrossOriginDatatypeParityInProcess(postgres, label);
    }
  }

  private static PostgreSQLContainer newPostgresContainer(DockerImageName imageName) {
    return LivePostgresTestContainers.newContainer(imageName);
  }

  private static Map<String, String> buildProperties(
      PostgreSQLContainer postgres, String versionLabel) {
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("dblog.boot-mode", "RUNTIME");
    properties.put("dblog.runtime.state-path", harness.statePathFor(versionLabel).toString());
    properties.put("dblog.sink.typed-h2.path", harness.sinkPath().toString());
    // Two source rows per dump scope — chunk size of 5 fits each scope in a single chunk.
    // Smaller would only slow tests; larger would skip the chunked-read path entirely.
    properties.put("dblog.chunk.size", "5");
    properties.put("dblog.source.adapter", "postgres");
    properties.put("dblog.source.id", SOURCE_ID);
    properties.put("dblog.source.tables[0]", SCHEMA_NAME + "." + WIDGETS.tableName());
    properties.put("dblog.source.tables[1]", SCHEMA_NAME + "." + THINGS.tableName());
    properties.put("dblog.source.postgres.jdbc-url", postgres.getJdbcUrl());
    properties.put("dblog.source.postgres.username", RUNTIME_USERNAME);
    properties.put("dblog.source.postgres.password", RUNTIME_PASSWORD);
    properties.put("dblog.source.postgres.publication-name", "vm_pub_widgets");
    properties.put("dblog.source.postgres.slot-name", "vm_slot_widgets");
    return properties;
  }

  private static void initializeSource(PostgreSQLContainer postgres) throws Exception {
    try (Connection connection =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Statement statement = connection.createStatement()) {
      PostgresTestUserGrants.applyDblogRuntimeRole(statement, DATABASE_NAME);
      statement.execute("CREATE TYPE widget_status AS ENUM ('active','inactive')");
      statement.execute(
          "CREATE TABLE public.widgets ("
              + "id BIGINT PRIMARY KEY,"
              + "is_active BOOLEAN NOT NULL,"
              + "count_value INTEGER NOT NULL,"
              + "score DOUBLE PRECISION NOT NULL,"
              + "price NUMERIC(18,4) NOT NULL,"
              + "name VARCHAR(64) NOT NULL,"
              + "description TEXT,"
              + "status widget_status NOT NULL,"
              + "payload BYTEA,"
              + "external_id UUID NOT NULL,"
              + "metadata_xml XML,"
              + "metadata JSONB,"
              + "created_date DATE NOT NULL,"
              + "daily_window TIME NOT NULL,"
              + "created_at TIMESTAMPTZ NOT NULL)");
      statement.execute("ALTER TABLE public.widgets REPLICA IDENTITY FULL");
      statement.execute(
          "INSERT INTO public.widgets (id, is_active, count_value, score, price, name, description,"
              + " status, payload, external_id, metadata_xml, metadata, created_date, daily_window,"
              + " created_at) VALUES "
              + "(1, TRUE, 100, 1.5, 9.9900, 'one', 'first', 'active',"
              + " '\\x01020304'::bytea,"
              + " '00000000-0000-0000-0000-000000000001'::uuid,"
              + " XMLPARSE(CONTENT '<seed id=\"1\"/>'),"
              + " '{\"k\":\"v1\"}'::jsonb,"
              + " '2026-01-01', '12:34:56', '2026-01-01 12:00:00+00')");
      statement.execute(
          "INSERT INTO public.widgets (id, is_active, count_value, score, price, name, description,"
              + " status, payload, external_id, metadata_xml, metadata, created_date, daily_window,"
              + " created_at) VALUES "
              + "(2, FALSE, 200, 2.5, 19.9900, 'two', NULL, 'inactive', NULL,"
              + " '00000000-0000-0000-0000-000000000002'::uuid,"
              + " NULL,"
              + " '{\"k\":\"v2\"}'::jsonb,"
              + " '2026-01-02', '13:00:00', '2026-01-02 13:00:00+00')");
      statement.execute(
          "CREATE TABLE public.things (id BIGINT PRIMARY KEY, label VARCHAR(64) NOT NULL)");
      statement.execute("ALTER TABLE public.things REPLICA IDENTITY FULL");
      statement.execute("INSERT INTO public.things (id, label) VALUES (10, 'thing-ten')");
      statement.execute("ALTER TYPE widget_status OWNER TO " + RUNTIME_USERNAME);
      statement.execute("ALTER TABLE public.widgets OWNER TO " + RUNTIME_USERNAME);
      statement.execute("ALTER TABLE public.things OWNER TO " + RUNTIME_USERNAME);
    }
  }

  private static void insertStreamingRow(PostgreSQLContainer postgres) throws Exception {
    try (Connection writer =
            DriverManager.getConnection(postgres.getJdbcUrl(), RUNTIME_USERNAME, RUNTIME_PASSWORD);
        Statement statement = writer.createStatement()) {
      statement.execute(
          "INSERT INTO public.widgets (id, is_active, count_value, score, price, name, description,"
              + " status, payload, external_id, metadata_xml, metadata, created_date, daily_window,"
              + " created_at) VALUES "
              + "(99, TRUE, 999, 9.5, 999.9900, 'live-99', 'streaming write', 'active',"
              + " '\\xAABBCC'::bytea,"
              + " '00000000-0000-0000-0000-0000000000ff'::uuid,"
              + " XMLPARSE(CONTENT '<live/>'),"
              + " '{\"source\":\"live\"}'::jsonb,"
              + " '2026-04-18', '15:00:00', '2026-04-18 15:00:00+00')");
    }
  }

  private static void assertSinkRowsForVersion(String image) throws Exception {
    Map<String, Object> rowOne =
        TypedSinkReader.readRowByPrimaryKey(harness.sinkPath(), WIDGETS, "id", 1L)
            .orElseThrow(() -> new AssertionError("widgets row id=1 missing for " + image));
    Map<String, Object> rowTwo =
        TypedSinkReader.readRowByPrimaryKey(harness.sinkPath(), WIDGETS, "id", 2L)
            .orElseThrow(() -> new AssertionError("widgets row id=2 missing for " + image));
    Map<String, Object> rowNinetyNine =
        TypedSinkReader.readRowByPrimaryKey(harness.sinkPath(), WIDGETS, "id", 99L)
            .orElseThrow(
                () -> new AssertionError("streaming widgets row id=99 missing for " + image));
    Map<String, Object> thingTen =
        TypedSinkReader.readRowByPrimaryKey(harness.sinkPath(), THINGS, "id", 10L)
            .orElseThrow(() -> new AssertionError("things row id=10 missing for " + image));

    assertThat(rowOne)
        .containsEntry("is_active", Boolean.TRUE)
        .containsEntry("count_value", 100L)
        .containsEntry("score", 1.5)
        .containsEntry("price", new BigDecimal("9.9900"))
        .containsEntry("name", "one")
        .containsEntry("description", "first")
        .containsEntry("status", "active")
        .containsEntry("external_id", UUID.fromString("00000000-0000-0000-0000-000000000001"));
    assertThat((byte[]) rowOne.get("payload"))
        .as("BYTEA round-trip on seed row")
        .containsExactly((byte) 0x01, (byte) 0x02, (byte) 0x03, (byte) 0x04);
    assertThat(String.valueOf(rowOne.get("metadata_xml"))).contains("<seed");
    assertThat(String.valueOf(rowOne.get("created_date"))).isEqualTo("2026-01-01");
    assertThat(String.valueOf(rowOne.get("daily_window"))).startsWith("12:34:56");
    // TIMESTAMPTZ value depends on the session timezone; assert non-null rather than pinning a
    // wall-clock string.
    assertThat(rowOne.get("created_at")).isNotNull();
    assertThat(String.valueOf(rowOne.get("metadata"))).contains("\"k\"");

    assertThat(rowTwo).containsEntry("description", null).containsEntry("payload", null);
    assertThat(rowTwo.get("status")).isEqualTo("inactive");

    assertThat(rowNinetyNine.get("name")).isEqualTo("live-99");
    assertThat((byte[]) rowNinetyNine.get("payload"))
        .containsExactly((byte) 0xAA, (byte) 0xBB, (byte) 0xCC);
    assertThat(rowNinetyNine.get("external_id"))
        .isEqualTo(UUID.fromString("00000000-0000-0000-0000-0000000000ff"));
    assertThat(rowNinetyNine.get("created_at"))
        .as("live TIMESTAMPTZ column must decode to a temporal value, never a raw pgoutput String")
        .isNotInstanceOf(String.class)
        .isInstanceOf(Timestamp.class);
    assertThat(((Timestamp) rowNinetyNine.get("created_at")).toInstant())
        .isEqualTo(Instant.parse("2026-04-18T15:00:00Z"));

    assertThat(thingTen.get("label")).isEqualTo("thing-ten");
    assertThat(TypedSinkReader.countRows(harness.sinkPath(), THINGS)).isEqualTo(1L);
  }

  /**
   * Exercises real PostgreSQL SELECT-vs-pgoutput parity on the already-running server container:
   * TIMESTAMPTZ live Instant decoding, timestamp without time zone PK collision suppression,
   * ENUM PK keyset chunking + DELETE, >2KB unchanged TOAST UPDATE reconstruction, and float8
   * NaN/Infinity across both SELECT and LOG origins.
   */
  private static void verifyCrossOriginDatatypeParityInProcess(
      PostgreSQLContainer postgres, String versionLabel) throws Exception {
    TableId tsPkTable = new TableId(DATABASE_NAME, SCHEMA_NAME, "ts_pk_events");
    TableId enumPkTable = new TableId(DATABASE_NAME, SCHEMA_NAME, "enum_pk_widgets");
    TableId toastTable = new TableId(DATABASE_NAME, SCHEMA_NAME, "toast_docs");
    TableId floatTable = new TableId(DATABASE_NAME, SCHEMA_NAME, "float_specials");
    String largeToastBody = "pg-toast-payload-".repeat(250); // 4,250 bytes (> 2 KB TOAST)

    try (Connection admin =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Statement statement = admin.createStatement()) {
      statement.execute(
          "CREATE TABLE public.ts_pk_events ("
              + "event_ts TIMESTAMP WITHOUT TIME ZONE PRIMARY KEY, "
              + "label TEXT NOT NULL)");
      statement.execute("ALTER TABLE public.ts_pk_events REPLICA IDENTITY FULL");
      statement.execute(
          "INSERT INTO public.ts_pk_events (event_ts, label) VALUES "
              + "('2026-03-29 02:30:00.123456', 'snapshot-v1'), "
              + "('2026-03-29 04:15:00.654321', 'surviving-v1')");

      statement.execute(
          "CREATE TABLE public.enum_pk_widgets ("
              + "status widget_status PRIMARY KEY, "
              + "label TEXT NOT NULL)");
      statement.execute("ALTER TABLE public.enum_pk_widgets REPLICA IDENTITY FULL");
      statement.execute(
          "INSERT INTO public.enum_pk_widgets (status, label) VALUES "
              + "('active', 'enum-active'), ('inactive', 'enum-inactive')");

      statement.execute(
          "CREATE TABLE public.toast_docs ("
              + "id BIGINT PRIMARY KEY, "
              + "status TEXT NOT NULL, "
              + "big_doc TEXT NOT NULL)");
      statement.execute("ALTER TABLE public.toast_docs ALTER COLUMN big_doc SET STORAGE EXTERNAL");
      statement.execute("ALTER TABLE public.toast_docs REPLICA IDENTITY FULL");
      statement.execute(
          "INSERT INTO public.toast_docs (id, status, big_doc) VALUES "
              + "(1, 'draft', '" + largeToastBody + "')");

      statement.execute(
          "CREATE TABLE public.float_specials ("
              + "id BIGINT PRIMARY KEY, "
              + "reading DOUBLE PRECISION NOT NULL)");
      statement.execute("ALTER TABLE public.float_specials REPLICA IDENTITY FULL");
      statement.execute(
          "INSERT INTO public.float_specials (id, reading) VALUES "
              + "(1, 'NaN'::double precision), "
              + "(2, 'Infinity'::double precision), "
              + "(3, '-Infinity'::double precision)");

      statement.execute("ALTER TABLE public.ts_pk_events OWNER TO " + RUNTIME_USERNAME);
      statement.execute("ALTER TABLE public.enum_pk_widgets OWNER TO " + RUNTIME_USERNAME);
      statement.execute("ALTER TABLE public.toast_docs OWNER TO " + RUNTIME_USERNAME);
      statement.execute("ALTER TABLE public.float_specials OWNER TO " + RUNTIME_USERNAME);
    }

    LocalDateTime collidingTs = LocalDateTime.parse("2026-03-29T02:30:00.123456");
    LocalDateTime survivingTs = LocalDateTime.parse("2026-03-29T04:15:00.654321");
    AtomicBoolean injectedTsCollision = new AtomicBoolean(false);
    SourceAdapter hookingAdapter =
        wrapChunkReaderHook(
            new PostgresSourceAdapter(),
            (schema, chunk) -> {
              if (schema.tableId().equals(tsPkTable)
                  && chunk.isPresent()
                  && chunk.get().rows().stream()
                      .anyMatch(row -> collidingTs.equals(row.get("event_ts")))
                  && injectedTsCollision.compareAndSet(false, true)) {
                try (Connection writer =
                        DriverManager.getConnection(
                            postgres.getJdbcUrl(), RUNTIME_USERNAME, RUNTIME_PASSWORD);
                    Statement stmt = writer.createStatement()) {
                  stmt.execute(
                      "UPDATE public.ts_pk_events SET label = 'in-window-live-v2' "
                          + "WHERE event_ts = '2026-03-29 02:30:00.123456'");
                } catch (Exception ex) {
                  throw new SQLException("Failed to inject in-window PG timestamp PK collision", ex);
                }
              }
            });

    RelationalSourceConfig config =
        new RelationalSourceConfig(
            SOURCE_ID + "-parity",
            postgres.getJdbcUrl(),
            RUNTIME_USERNAME,
            RUNTIME_PASSWORD,
            DATABASE_NAME,
            List.of(
                "public.widgets",
                "public.ts_pk_events",
                "public.enum_pk_widgets",
                "public.toast_docs",
                "public.float_specials"),
            Map.of(
                "postgres.publicationName", "vm_pub_parity",
                "postgres.slotName", "vm_slot_parity"),
            false);

    List<ChangeEvent> captured = new CopyOnWriteArrayList<>();
    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(harness.statePathFor(versionLabel + "-parity"));
        DbLogApplication<?> app =
            DbLogApplication.open(hookingAdapter, config, stateStore, null, captured::addAll, 1)) {
      // 1) Dump ts_pk_events (with deterministic in-window UPDATE on colliding timestamp PK).
      DumpRequest tsReq = app.submit(DumpScope.TABLE, tsPkTable, List.of());
      app.processPendingRequests(Duration.ofMillis(50));
      assertThat(stateStore.dumpRequests().loadStatus(tsReq.requestId()).orElseThrow().state())
          .isEqualTo(DumpRequestState.COMPLETED);

      // 2) Dump enum_pk_widgets with chunkSize=1 (exercises CAST(? AS enum) keyset pagination).
      DumpRequest enumReq = app.submit(DumpScope.TABLE, enumPkTable, List.of());
      app.processPendingRequests(Duration.ofMillis(50));
      assertThat(stateStore.dumpRequests().loadStatus(enumReq.requestId()).orElseThrow().state())
          .isEqualTo(DumpRequestState.COMPLETED);

      // 3) Dump float_specials (SELECT-origin NaN, +Infinity, -Infinity).
      DumpRequest floatReq = app.submit(DumpScope.TABLE, floatTable, List.of());
      app.processPendingRequests(Duration.ofMillis(50));
      assertThat(stateStore.dumpRequests().loadStatus(floatReq.requestId()).orElseThrow().state())
          .isEqualTo(DumpRequestState.COMPLETED);

      // 4) Drive live streaming mutations: TIMESTAMPTZ insert, ENUM PK delete, >2KB TOAST update,
      // and float8 NaN/+Inf/-Inf inserts.
      try (Connection writer =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), RUNTIME_USERNAME, RUNTIME_PASSWORD);
          Statement stmt = writer.createStatement()) {
        stmt.execute(
            "INSERT INTO public.widgets (id, is_active, count_value, score, price, name, description,"
                + " status, payload, external_id, metadata_xml, metadata, created_date, daily_window,"
                + " created_at) VALUES "
                + "(199, TRUE, 199, 1.5, 19.9900, 'parity-199', 'parity', 'active', '\\x01'::bytea,"
                + " '00000000-0000-0000-0000-000000000199'::uuid, NULL, '{\"p\":1}'::jsonb,"
                + " '2026-04-18', '15:00:00', '2026-04-18 15:00:00+00')");
        stmt.execute("DELETE FROM public.enum_pk_widgets WHERE status = 'active'");
        stmt.execute("UPDATE public.toast_docs SET status = 'published' WHERE id = 1");
        stmt.execute(
            "INSERT INTO public.float_specials (id, reading) VALUES "
                + "(4, 'NaN'::double precision), "
                + "(5, 'Infinity'::double precision), "
                + "(6, '-Infinity'::double precision)");
      }
      drainUntil(
          app,
          () ->
              captured.stream()
                      .anyMatch(
                          e ->
                              e.tableId().equals(WIDGETS)
                                  && e.captureOrigin() == CaptureOrigin.LOG
                                  && Long.valueOf(199L).equals(e.primaryKey().get("id")))
                  && captured.stream()
                      .anyMatch(
                          e ->
                              e.tableId().equals(enumPkTable)
                                  && e.operationType() == OperationType.DELETE)
                  && captured.stream()
                      .anyMatch(
                          e ->
                              e.tableId().equals(toastTable)
                                  && e.operationType() == OperationType.UPDATE)
                  && captured.stream()
                          .filter(
                              e ->
                                  e.tableId().equals(floatTable)
                                      && e.captureOrigin() == CaptureOrigin.LOG)
                          .count()
                      >= 3,
          Duration.ofSeconds(15));
    }

    // Assert live widgets created_at decoded as a real java.time.Instant (not raw String!).
    ChangeEvent liveWidget =
        captured.stream()
            .filter(
                e ->
                    e.tableId().equals(WIDGETS)
                        && e.captureOrigin() == CaptureOrigin.LOG
                        && Long.valueOf(199L).equals(e.primaryKey().get("id")))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Missing live widgets row 199"));
    assertThat(liveWidget.afterRow().get("created_at"))
        .as("live pgoutput TIMESTAMPTZ must be decoded to Instant, not raw String")
        .isInstanceOf(Instant.class)
        .isEqualTo(Instant.parse("2026-04-18T15:00:00Z"));

    // Assert timestamp without time zone PK collision evicted stale SELECT row.
    List<ChangeEvent> tsEvents =
        captured.stream().filter(e -> e.tableId().equals(tsPkTable)).toList();
    assertThat(
            tsEvents.stream()
                .filter(e -> collidingTs.equals(e.primaryKey().get("event_ts")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
              assertThat(e.afterRow().get("label")).isEqualTo("in-window-live-v2");
            });
    assertThat(
            tsEvents.stream()
                .filter(e -> survivingTs.equals(e.primaryKey().get("event_ts")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.SELECT);
              assertThat(e.afterRow().get("label")).isEqualTo("surviving-v1");
            });

    // Assert ENUM PK chunk read (2 rows across chunkSize=1) and live DELETE succeeded.
    List<ChangeEvent> enumEvents =
        captured.stream().filter(e -> e.tableId().equals(enumPkTable)).toList();
    assertThat(
            enumEvents.stream()
                .filter(e -> e.captureOrigin() == CaptureOrigin.SELECT)
                .map(e -> e.primaryKey().get("status"))
                .toList())
        .containsExactlyInAnyOrder("active", "inactive");
    assertThat(
            enumEvents.stream()
                .filter(e -> e.operationType() == OperationType.DELETE)
                .toList())
        .singleElement()
        .satisfies(e -> assertThat(e.primaryKey().get("status")).isEqualTo("active"));

    // Assert >2KB unchanged TOAST UPDATE preserved full payload.
    assertThat(captured.stream().filter(e -> e.tableId().equals(toastTable)).toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.operationType()).isEqualTo(OperationType.UPDATE);
              assertThat(e.afterRow().get("status")).isEqualTo("published");
              assertThat(e.afterRow().get("big_doc")).isEqualTo(largeToastBody);
            });

    // Assert float8 NaN/+Infinity/-Infinity matched across SELECT (1..3) and LOG (4..6).
    List<ChangeEvent> floatEvents =
        captured.stream().filter(e -> e.tableId().equals(floatTable)).toList();
    assertThat(floatEvents).hasSize(6);
    assertThat(floatEvents.stream().filter(e -> Long.valueOf(1L).equals(e.primaryKey().get("id"))).findFirst().orElseThrow().afterRow().get("reading"))
        .isEqualTo(Double.NaN);
    assertThat(floatEvents.stream().filter(e -> Long.valueOf(2L).equals(e.primaryKey().get("id"))).findFirst().orElseThrow().afterRow().get("reading"))
        .isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(floatEvents.stream().filter(e -> Long.valueOf(3L).equals(e.primaryKey().get("id"))).findFirst().orElseThrow().afterRow().get("reading"))
        .isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(floatEvents.stream().filter(e -> Long.valueOf(4L).equals(e.primaryKey().get("id"))).findFirst().orElseThrow().afterRow().get("reading"))
        .isEqualTo(Double.NaN);
    assertThat(floatEvents.stream().filter(e -> Long.valueOf(5L).equals(e.primaryKey().get("id"))).findFirst().orElseThrow().afterRow().get("reading"))
        .isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(floatEvents.stream().filter(e -> Long.valueOf(6L).equals(e.primaryKey().get("id"))).findFirst().orElseThrow().afterRow().get("reading"))
        .isEqualTo(Double.NEGATIVE_INFINITY);
  }

  private static void drainUntil(
      DbLogApplication<?> app, BooleanSupplier condition, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      app.drainStreaming(Duration.ofMillis(100));
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(50L);
    }
    throw new AssertionError("Timed out waiting for expected live streaming events");
  }

  @FunctionalInterface
  private interface ChunkHook {
    void afterChunkRead(TableSchema schema, Optional<Chunk> chunk) throws SQLException;
  }

  private static SourceAdapter wrapChunkReaderHook(
      PostgresSourceAdapter delegate, ChunkHook hook) {
    return new SourceAdapter() {
      @Override
      public String key() {
        return delegate.key();
      }

      @Override
      public String displayName() {
        return delegate.displayName();
      }

      @Override
      public SourceDialect dialect() {
        return delegate.dialect();
      }

      @Override
      public void validateSourceConfig(RelationalSourceConfig config) {
        delegate.validateSourceConfig(config);
      }

      @Override
      public SourcePreflight preflight() {
        return delegate.preflight();
      }

      @Override
      public List<TableSchema> inspectSchemas(RelationalSourceConfig config) {
        return delegate.inspectSchemas(config);
      }

      @Override
      public SourceConnections openConnections(RelationalSourceConfig config) {
        return delegate.openConnections(config);
      }

      @Override
      public OpenedSourceRuntime<? extends SourceTransaction<?>> openRuntime(
          RelationalSourceConfig config,
          RuntimeStateStore stateStore,
          List<TableSchema> contractSchemas) {
        return openRuntime(config, stateStore, contractSchemas, NoopTap.INSTANCE);
      }

      @Override
      public OpenedSourceRuntime<? extends SourceTransaction<?>> openRuntime(
          RelationalSourceConfig config,
          RuntimeStateStore stateStore,
          List<TableSchema> contractSchemas,
          Tap tap) {
        SourceChunkReader reader = delegate.chunkReader();
        SourceChunkReader wrappedReader =
            new SourceChunkReader() {
              @Override
              public Optional<PrimaryKeyTuple> tableScanUpperBoundPrimaryKeyTuple(
                  Connection connection, TableSchema schema) throws SQLException {
                return reader.tableScanUpperBoundPrimaryKeyTuple(connection, schema);
              }

              @Override
              public Optional<Chunk> nextTableChunk(
                  Connection connection,
                  String jobId,
                  TableSchema schema,
                  PrimaryKeyTuple startAfterPrimaryKey,
                  PrimaryKeyTuple stopAtPrimaryKey,
                  int chunkSize)
                  throws SQLException {
                Optional<Chunk> chunk =
                    reader.nextTableChunk(
                        connection, jobId, schema, startAfterPrimaryKey, stopAtPrimaryKey, chunkSize);
                hook.afterChunkRead(schema, chunk);
                return chunk;
              }

              @Override
              public Optional<Chunk> targetedPrimaryKeyTuples(
                  Connection connection,
                  String jobId,
                  TableSchema schema,
                  List<PrimaryKeyTuple> requestedPrimaryKeys)
                  throws SQLException {
                return reader.targetedPrimaryKeyTuples(
                    connection, jobId, schema, requestedPrimaryKeys);
              }
            };
        return delegate.openRuntime(
            config,
            stateStore,
            contractSchemas,
            delegate.openConnections(config),
            wrappedReader,
            tap);
      }
    };
  }
}
