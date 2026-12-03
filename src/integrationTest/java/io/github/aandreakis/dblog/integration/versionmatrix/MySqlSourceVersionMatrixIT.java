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
import io.github.aandreakis.dblog.adapter.mysql.MySqlSourceAdapter;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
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
import io.github.aandreakis.dblog.testsupport.LiveMySqlTestContainers;
import io.github.aandreakis.dblog.testsupport.MySqlTestUserGrants;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestFactory;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Per-MySQL-version compatibility check that drives the full DBLog process against each
 * supported server version. Each iteration:
 *
 * <ul>
 *   <li>Boots a Testcontainers-managed MySQL with binlog enabled
 *   <li>Initializes a multi-type {@code widgets} table covering every {@code NeutralColumnType}
 *       the MySQL adapter recognises (boolean, integer, float, decimal, string, enum_string,
 *       binary, json, date, time, timestamp), plus a small {@code things} companion exercised
 *       by the ALL_TABLES dump
 *   <li>Spawns the production-shipped {@code dblog-impl-<version>.jar} as a child JVM and
 *       drives PRIMARY_KEYS, TABLE, and ALL_TABLES dumps over the HTTP control plane
 *   <li>Drives a streaming binlog write and waits for the runtime to acknowledge it
 *   <li>Polls the source's {@code dblog_meta.heartbeats} singleton row for population
 *   <li>SIGTERMs the child to trigger DBLog's production shutdown hook, then opens the typed
 *       sink's H2 file directly and asserts every typed value round-tripped end-to-end
 * </ul>
 *
 * The typed sink's H2 file is shared across every MySQL version in this class — proving the
 * sink schema built from one version remains usable, with the same DDL, by every other version.
 */
@Tag("integration-version-matrix")
class MySqlSourceVersionMatrixIT {
  private static final String SINK_FILE_NAME = "mysql-shared-sink";
  private static final String SOURCE_ID = "mysql-source";
  private static final String DATABASE_NAME = "appdb";
  private static final TableId WIDGETS = new TableId(SOURCE_ID, DATABASE_NAME, "widgets");
  private static final TableId THINGS = new TableId(SOURCE_ID, DATABASE_NAME, "things");

  private static VersionMatrixHarness harness;

  @BeforeAll
  static void initHarness() throws Exception {
    harness = VersionMatrixHarness.forVendor(MySqlSourceVersionMatrixIT.class, SINK_FILE_NAME);
  }

  @AfterAll
  static void releaseHarness() {
    harness = null;
  }

  @TestFactory
  Collection<DynamicTest> drivesFullPipelineAcrossVerifiedMysqlVersions() {
    assumeDockerIsAvailable();
    return VersionMatrixImages.readMySqlImages().stream()
        .map(image -> DynamicTest.dynamicTest(image, () -> verifyMysqlImage(image)))
        .toList();
  }

  private static void verifyMysqlImage(String image) throws Exception {
    String label = VersionMatrixImages.imageLabel(image);
    try (MySQLContainer mysql = newMysqlContainer(DockerImageName.parse(image))) {
      mysql.start();
      MySqlTestUserGrants.applyDblogUserGrants(mysql, DATABASE_NAME);
      initializeSource(mysql);

      try (FullProcessDbLogLauncher launcher =
          FullProcessDbLogLauncher.launch(buildProperties(mysql, label), harness.logFileFor(label))) {
        harness.runDumpAndStreamingSequence(
            launcher,
            WIDGETS,
            List.of("1", "2"),
            () -> insertStreamingRow(mysql));
        harness.awaitHeartbeatPopulated(
            () -> DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword()),
            MatrixTimeouts.HEARTBEAT_POPULATED);
      }

      assertSinkRowsForVersion(image);
      harness.assertSinkSchemaStableAcrossVersions();
      verifyCrossOriginDatatypeParityInProcess(mysql, label);
    }
  }

  private static MySQLContainer newMysqlContainer(DockerImageName imageName) {
    return LiveMySqlTestContainers.newContainer(imageName, "223390");
  }

  private static Map<String, String> buildProperties(MySQLContainer mysql, String versionLabel) {
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("dblog.boot-mode", "RUNTIME");
    properties.put("dblog.runtime.state-path", harness.statePathFor(versionLabel).toString());
    properties.put("dblog.sink.typed-h2.path", harness.sinkPath().toString());
    // Two source rows per dump scope — chunk size of 5 fits each scope in a single chunk.
    // Smaller would only slow tests; larger would skip the chunked-read path entirely.
    properties.put("dblog.chunk.size", "5");
    properties.put("dblog.source.adapter", "mysql");
    properties.put("dblog.source.id", SOURCE_ID);
    properties.put("dblog.source.tables[0]", DATABASE_NAME + "." + WIDGETS.tableName());
    properties.put("dblog.source.tables[1]", DATABASE_NAME + "." + THINGS.tableName());
    properties.put("dblog.source.mysql.jdbc-url", mysql.getJdbcUrl());
    properties.put("dblog.source.mysql.username", "dblog");
    properties.put("dblog.source.mysql.password", "dblog");
    properties.put("dblog.source.mysql.server-id", "223391");
    return properties;
  }

  private static void initializeSource(MySQLContainer mysql) throws Exception {
    try (Connection connection =
            DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
        Statement statement = connection.createStatement()) {
      // Multi-type widgets covers every NeutralColumnType the MySQL adapter recognises. UUID has
      // no native MySQL column type and the dialect-mapping branch is unreachable for stock
      // 8.x/9.x — deliberately omitted.
      statement.execute(
          "CREATE TABLE appdb.widgets ("
              + "id BIGINT PRIMARY KEY,"
              + "is_active TINYINT(1) NOT NULL,"
              + "count_value INT NOT NULL,"
              + "score DOUBLE NOT NULL,"
              + "price DECIMAL(18,4) NOT NULL,"
              + "name VARCHAR(64) NOT NULL,"
              + "description TEXT,"
              + "status ENUM('active','inactive') NOT NULL,"
              + "payload VARBINARY(64),"
              + "metadata JSON,"
              + "created_date DATE NOT NULL,"
              + "daily_window TIME(6) NOT NULL,"
              + "created_at TIMESTAMP(6) NOT NULL)");
      statement.execute(
          "INSERT INTO appdb.widgets (id, is_active, count_value, score, price, name, description,"
              + " status, payload, metadata, created_date, daily_window, created_at) VALUES"
              + " (1, 1, 100, 1.5, 9.9900, 'one', 'first', 'active', X'01020304',"
              + " JSON_OBJECT('k','v1'), '2026-01-01', '12:34:56.789012',"
              + " '2026-01-01 12:00:00.000000')");
      statement.execute(
          "INSERT INTO appdb.widgets (id, is_active, count_value, score, price, name, description,"
              + " status, payload, metadata, created_date, daily_window, created_at) VALUES"
              + " (2, 0, 200, 2.5, 19.9900, 'two', NULL, 'inactive', NULL,"
              + " JSON_OBJECT('k','v2'), '2026-01-02', '13:00:00',"
              + " '2026-01-02 13:00:00.000000')");
      statement.execute(
          "CREATE TABLE appdb.things (id BIGINT PRIMARY KEY, label VARCHAR(64) NOT NULL)");
      statement.execute("INSERT INTO appdb.things (id, label) VALUES (10, 'thing-ten')");
    }
  }

  private static void insertStreamingRow(MySQLContainer mysql) throws Exception {
    try (Connection writer =
            DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
        Statement statement = writer.createStatement()) {
      statement.execute(
          "INSERT INTO appdb.widgets (id, is_active, count_value, score, price, name, description,"
              + " status, payload, metadata, created_date, daily_window, created_at) VALUES"
              + " (99, 1, 999, 9.5, 999.9900, 'live-99', 'streaming write', 'active',"
              + " X'AABBCC', JSON_OBJECT('source','live'), '2026-04-18', '15:00:00',"
              + " '2026-04-18 15:00:00')");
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

    // Per-type round-trip on the seed row. We compare values rather than JDBC return classes —
    // the contract being verified is "the typed sink stores and returns the same value the
    // source produced", not "H2 maps DATE to java.sql.Date".
    assertThat(rowOne)
        .containsEntry("is_active", Boolean.TRUE)
        .containsEntry("count_value", 100L)
        .containsEntry("score", 1.5)
        .containsEntry("price", new BigDecimal("9.9900"))
        .containsEntry("name", "one")
        .containsEntry("description", "first")
        .containsEntry("status", "active");
    assertThat((byte[]) rowOne.get("payload"))
        .as("VARBINARY round-trip on seed row")
        .containsExactly((byte) 0x01, (byte) 0x02, (byte) 0x03, (byte) 0x04);
    assertThat(String.valueOf(rowOne.get("created_date"))).isEqualTo("2026-01-01");
    assertThat(String.valueOf(rowOne.get("daily_window"))).startsWith("12:34:56");
    // TIMESTAMP value depends on the session timezone of the source connection, which the
    // testcontainers default differs from the JVM default — assert the column is populated
    // rather than pinning a wall-clock string.
    assertThat(rowOne.get("created_at")).isNotNull();
    assertThat(String.valueOf(rowOne.get("metadata"))).contains("\"k\"");

    // Nullable columns must arrive as nulls, not as empty strings or zero values.
    assertThat(rowTwo).containsEntry("description", null).containsEntry("payload", null);
    assertThat(rowTwo.get("status")).isEqualTo("inactive");

    // Streaming write made it through the binlog → adapter → pump → sink chain.
    assertThat(rowNinetyNine.get("name")).isEqualTo("live-99");
    assertThat((byte[]) rowNinetyNine.get("payload"))
        .containsExactly((byte) 0xAA, (byte) 0xBB, (byte) 0xCC);

    // ALL_TABLES populated the companion table.
    assertThat(thingTen.get("label")).isEqualTo("thing-ten");
    assertThat(TypedSinkReader.countRows(harness.sinkPath(), THINGS)).isEqualTo(1L);
  }

  /**
   * Exercises real MySQL SELECT-vs-binlog parity on the already-running server container:
   * DATETIME PK collision suppression, BIT(16) big-endian byte parity, INT UNSIGNED and BIGINT
   * UNSIGNED MAX PK/non-PK parity, and ENUM/SET PK and non-PK string parity.
   */
  private static void verifyCrossOriginDatatypeParityInProcess(
      MySQLContainer mysql, String versionLabel) throws Exception {
    String paritySourceId = SOURCE_ID + "-parity";
    TableId datetimePkTable = new TableId(paritySourceId, DATABASE_NAME, "datetime_pk_events");
    TableId bit16Table = new TableId(paritySourceId, DATABASE_NAME, "bit16_parity");
    TableId unsignedTable = new TableId(paritySourceId, DATABASE_NAME, "unsigned_parity");
    TableId enumSetTable = new TableId(paritySourceId, DATABASE_NAME, "enum_set_parity");

    LocalDateTime collidingDt = LocalDateTime.parse("2026-03-29T02:30:00.123");
    LocalDateTime survivingDt = LocalDateTime.parse("2026-03-29T04:15:00.456");
    byte[] bit512 = new byte[] {0x02, 0x00};
    byte[] bitOne = new byte[] {0x00, 0x01};
    byte[] bitZero = new byte[] {0x00, 0x00};
    BigInteger uint64Max = new BigInteger("18446744073709551615");
    BigInteger uint64HighBit = new BigInteger("9223372036854775808");
    BigInteger uint64Live = new BigInteger("18446744073709551614");

    try (Connection admin =
            DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
        Statement statement = admin.createStatement()) {
      statement.execute(
          "CREATE TABLE appdb.datetime_pk_events ("
              + "event_at DATETIME(3) PRIMARY KEY, "
              + "label VARCHAR(64) NOT NULL)");
      statement.execute(
          "INSERT INTO appdb.datetime_pk_events (event_at, label) VALUES "
              + "('2026-03-29 02:30:00.123', 'snapshot-v1'), "
              + "('2026-03-29 04:15:00.456', 'surviving-v1')");

      statement.execute(
          "CREATE TABLE appdb.bit16_parity ("
              + "mask BIT(16) PRIMARY KEY, "
              + "flags BIT(16) NOT NULL, "
              + "label VARCHAR(64) NOT NULL)");
      statement.execute(
          "INSERT INTO appdb.bit16_parity (mask, flags, label) VALUES "
              + "(b'0000001000000000', b'0000001000000000', 'bit-512-v1'), "
              + "(b'0000000000000001', b'0000000000000000', 'bit-one-v1')");

      statement.execute(
          "CREATE TABLE appdb.unsigned_parity ("
              + "id BIGINT UNSIGNED PRIMARY KEY, "
              + "counter INT UNSIGNED NOT NULL, "
              + "label VARCHAR(64) NOT NULL)");
      statement.execute(
          "INSERT INTO appdb.unsigned_parity (id, counter, label) VALUES "
              + "(18446744073709551615, 4294967295, 'max-unsigned-v1'), "
              + "(9223372036854775808, 3000000000, 'above-signed-v1')");

      statement.execute(
          "CREATE TABLE appdb.enum_set_parity ("
              + "status ENUM('active','pending','closed') PRIMARY KEY, "
              + "tags SET('alpha','beta','gamma') NOT NULL, "
              + "label VARCHAR(64) NOT NULL)");
      statement.execute(
          "INSERT INTO appdb.enum_set_parity (status, tags, label) VALUES "
              + "('active', 'alpha,gamma', 'enum-active-v1'), "
              + "('pending', 'beta', 'enum-pending-v1')");
    }

    AtomicBoolean injectedDtCollision = new AtomicBoolean(false);
    AtomicBoolean injectedBitCollision = new AtomicBoolean(false);
    AtomicBoolean injectedUnsignedCollision = new AtomicBoolean(false);
    AtomicBoolean injectedEnumCollision = new AtomicBoolean(false);
    SourceAdapter hookingAdapter =
        wrapChunkReaderHook(
            new MySqlSourceAdapter(),
            (schema, chunk) -> {
              if (chunk.isEmpty()) {
                return;
              }
              if (schema.tableId().equals(datetimePkTable)
                  && chunk.get().rows().stream()
                      .anyMatch(row -> collidingDt.equals(row.get("event_at")))
                  && injectedDtCollision.compareAndSet(false, true)) {
                executeAdminUpdate(
                    mysql,
                    "UPDATE appdb.datetime_pk_events SET label = 'in-window-live-v2' "
                        + "WHERE event_at = '2026-03-29 02:30:00.123'");
              } else if (schema.tableId().equals(bit16Table)
                  && chunk.get().rows().stream()
                      .anyMatch(
                          row ->
                              row.get("mask") instanceof byte[] bytes
                                  && Arrays.equals(bit512, bytes))
                  && injectedBitCollision.compareAndSet(false, true)) {
                executeAdminUpdate(
                    mysql,
                    "UPDATE appdb.bit16_parity SET label = 'bit-512-live-v2' "
                        + "WHERE mask = b'0000001000000000'");
              } else if (schema.tableId().equals(unsignedTable)
                  && chunk.get().rows().stream()
                      .anyMatch(row -> uint64Max.equals(row.get("id")))
                  && injectedUnsignedCollision.compareAndSet(false, true)) {
                executeAdminUpdate(
                    mysql,
                    "UPDATE appdb.unsigned_parity SET label = 'max-unsigned-live-v2' "
                        + "WHERE id = 18446744073709551615");
              } else if (schema.tableId().equals(enumSetTable)
                  && chunk.get().rows().stream()
                      .anyMatch(row -> "active".equals(row.get("status")))
                  && injectedEnumCollision.compareAndSet(false, true)) {
                executeAdminUpdate(
                    mysql,
                    "UPDATE appdb.enum_set_parity "
                        + "SET tags = 'alpha,beta,gamma', label = 'enum-active-live-v2' "
                        + "WHERE status = 'active'");
              }
            });

    RelationalSourceConfig config =
        new RelationalSourceConfig(
            paritySourceId,
            mysql.getJdbcUrl(),
            "dblog",
            "dblog",
            DATABASE_NAME,
            List.of(
                DATABASE_NAME + ".datetime_pk_events",
                DATABASE_NAME + ".bit16_parity",
                DATABASE_NAME + ".unsigned_parity",
                DATABASE_NAME + ".enum_set_parity"),
            Map.of("mysql.serverId", "223392"),
            false);

    List<ChangeEvent> captured = new CopyOnWriteArrayList<>();
    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(harness.statePathFor(versionLabel + "-parity"));
        DbLogApplication<?> app =
            DbLogApplication.open(hookingAdapter, config, stateStore, null, captured::addAll, 1)) {
      for (TableId table : List.of(datetimePkTable, bit16Table, unsignedTable, enumSetTable)) {
        DumpRequest req = app.submit(DumpScope.TABLE, table, List.of());
        app.processPendingRequests(Duration.ofMillis(50));
        assertThat(stateStore.dumpRequests().loadStatus(req.requestId()).orElseThrow().state())
            .isEqualTo(DumpRequestState.COMPLETED);
      }

      try (Connection writer =
              DriverManager.getConnection(
                  mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
          Statement stmt = writer.createStatement()) {
        stmt.execute(
            "INSERT INTO appdb.bit16_parity (mask, flags, label) VALUES "
                + "(b'0000000000000000', b'0000001000000000', 'bit-zero-live')");
        stmt.execute(
            "INSERT INTO appdb.unsigned_parity (id, counter, label) VALUES "
                + "(18446744073709551614, 4000000000, 'live-unsigned')");
        stmt.execute(
            "INSERT INTO appdb.enum_set_parity (status, tags, label) VALUES "
                + "('closed', 'beta,gamma', 'enum-closed-live')");
      }

      drainUntil(
          app,
          () ->
              captured.stream()
                      .anyMatch(
                          e ->
                              e.tableId().equals(bit16Table)
                                  && e.captureOrigin() == CaptureOrigin.LOG
                                  && e.primaryKey().get("mask") instanceof byte[] bytes
                                  && Arrays.equals(bitZero, bytes))
                  && captured.stream()
                      .anyMatch(
                          e ->
                              e.tableId().equals(unsignedTable)
                                  && e.captureOrigin() == CaptureOrigin.LOG
                                  && uint64Live.equals(e.primaryKey().get("id")))
                  && captured.stream()
                      .anyMatch(
                          e ->
                              e.tableId().equals(enumSetTable)
                                  && e.captureOrigin() == CaptureOrigin.LOG
                                  && "closed".equals(e.primaryKey().get("status"))),
          Duration.ofSeconds(15));
    }

    // 1) DATETIME(3) PK collision evicted stale SELECT row and preserved surviving SELECT row.
    List<ChangeEvent> dtEvents =
        captured.stream().filter(e -> e.tableId().equals(datetimePkTable)).toList();
    assertThat(
            dtEvents.stream()
                .filter(e -> collidingDt.equals(e.primaryKey().get("event_at")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
              assertThat(e.afterRow().get("label")).isEqualTo("in-window-live-v2");
            });
    assertThat(
            dtEvents.stream()
                .filter(e -> survivingDt.equals(e.primaryKey().get("event_at")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.SELECT);
              assertThat(e.afterRow().get("label")).isEqualTo("surviving-v1");
            });

    // 2) BIT(16) exact 2-byte big-endian parity across SELECT and binlog LOG + collision eviction.
    List<ChangeEvent> bitEvents =
        captured.stream().filter(e -> e.tableId().equals(bit16Table)).toList();
    assertThat(
            bitEvents.stream()
                .filter(
                    e ->
                        e.primaryKey().get("mask") instanceof byte[] bytes
                            && Arrays.equals(bit512, bytes))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
              assertThat((byte[]) e.afterRow().get("flags")).containsExactly(bit512);
              assertThat(e.afterRow().get("label")).isEqualTo("bit-512-live-v2");
            });
    assertThat(
            bitEvents.stream()
                .filter(
                    e ->
                        e.primaryKey().get("mask") instanceof byte[] bytes
                            && Arrays.equals(bitOne, bytes))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.SELECT);
              assertThat((byte[]) e.afterRow().get("flags")).containsExactly(bitZero);
            });
    assertThat(
            bitEvents.stream()
                .filter(
                    e ->
                        e.primaryKey().get("mask") instanceof byte[] bytes
                            && Arrays.equals(bitZero, bytes))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
              assertThat((byte[]) e.afterRow().get("flags")).containsExactly(bit512);
              assertThat(e.afterRow().get("label")).isEqualTo("bit-zero-live");
            });

    // 3) INT UNSIGNED and BIGINT UNSIGNED MAX PK + non-PK parity and collision eviction.
    List<ChangeEvent> unsignedEvents =
        captured.stream().filter(e -> e.tableId().equals(unsignedTable)).toList();
    assertThat(
            unsignedEvents.stream()
                .filter(e -> uint64Max.equals(e.primaryKey().get("id")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
              assertThat(e.afterRow().get("counter")).isEqualTo(4294967295L);
              assertThat(e.afterRow().get("label")).isEqualTo("max-unsigned-live-v2");
            });
    assertThat(
            unsignedEvents.stream()
                .filter(e -> uint64HighBit.equals(e.primaryKey().get("id")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.SELECT);
              assertThat(e.afterRow().get("counter")).isEqualTo(3000000000L);
            });
    assertThat(
            unsignedEvents.stream()
                .filter(e -> uint64Live.equals(e.primaryKey().get("id")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
              assertThat(e.afterRow().get("counter")).isEqualTo(4000000000L);
            });

    // 4) ENUM PK and SET non-PK label parity across SELECT and binlog LOG.
    List<ChangeEvent> enumSetEvents =
        captured.stream().filter(e -> e.tableId().equals(enumSetTable)).toList();
    assertThat(
            enumSetEvents.stream()
                .filter(e -> "active".equals(e.primaryKey().get("status")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
              assertThat(e.afterRow().get("tags")).isEqualTo("alpha,beta,gamma");
              assertThat(e.afterRow().get("label")).isEqualTo("enum-active-live-v2");
            });
    assertThat(
            enumSetEvents.stream()
                .filter(e -> "pending".equals(e.primaryKey().get("status")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.SELECT);
              assertThat(e.afterRow().get("tags")).isEqualTo("beta");
            });
    assertThat(
            enumSetEvents.stream()
                .filter(e -> "closed".equals(e.primaryKey().get("status")))
                .toList())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.captureOrigin()).isEqualTo(CaptureOrigin.LOG);
              assertThat(e.afterRow().get("tags")).isEqualTo("beta,gamma");
            });
  }

  private static void executeAdminUpdate(MySQLContainer mysql, String sql) throws SQLException {
    try (Connection writer =
            DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
        Statement stmt = writer.createStatement()) {
      stmt.execute(sql);
    }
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
    throw new AssertionError("Timed out waiting for expected MySQL live streaming events");
  }

  @FunctionalInterface
  private interface ChunkHook {
    void afterChunkRead(TableSchema schema, Optional<Chunk> chunk) throws SQLException;
  }

  private static SourceAdapter wrapChunkReaderHook(MySqlSourceAdapter delegate, ChunkHook hook) {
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
