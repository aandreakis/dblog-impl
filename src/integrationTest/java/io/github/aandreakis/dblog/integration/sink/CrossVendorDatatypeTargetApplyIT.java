package io.github.aandreakis.dblog.integration.sink;

import static io.github.aandreakis.dblog.testsupport.DockerAvailabilityGate.assumeDockerIsAvailable;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.sink.jdbc.JdbcApplyChangeEventSink;
import io.github.aandreakis.dblog.sink.jdbc.JdbcApplyTargetDialect;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import io.github.aandreakis.dblog.testsupport.SharedJdbcTargetContainers;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.Calendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TimeZone;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Tag("integration-docker")
class CrossVendorDatatypeTargetApplyIT {
  private static final LocalTime MYSQL_TIME_INSERT = LocalTime.parse("12:34:56.789012");
  private static final LocalTime MYSQL_TIME_UPDATE = LocalTime.parse("09:08:07.654321");
  // PostgreSQL TIMETZ values reach the sink as their neutral LocalTime wall-clock component.
  private static final LocalTime POSTGRES_TIMETZ_INSERT = LocalTime.parse("10:15:30.246810");
  private static final LocalTime POSTGRES_TIMETZ_UPDATE = LocalTime.parse("21:14:13.135790");

  @BeforeAll
  static void startSharedTargets() {
    assumeDockerIsAvailable();
    SharedJdbcTargetContainers.start();
  }

  @BeforeEach
  void resetSharedTargets() throws Exception {
    SharedJdbcTargetContainers.resetMySql();
    SharedJdbcTargetContainers.resetPostgres();
  }

  @Test
  void coercesMySqlShapedValuesIntoRepresentativePostgresTargetTypes() throws Exception {
    assumeDockerIsAvailable();
    TableId tableId = new TableId("appdb", "public", "typed_values");

    try (PostgreSQLContainer postgres = SharedJdbcTargetContainers.postgres()) {
      try (Connection connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          Statement statement = connection.createStatement()) {
        statement.execute(
            "CREATE TABLE public.typed_values ("
                + "id BIGINT PRIMARY KEY, "
                + "decimal_value NUMERIC(20,2) NOT NULL, "
                + "binary_value BYTEA NOT NULL, "
                + "timestamp_value TIMESTAMPTZ NOT NULL, "
                + "date_value DATE NOT NULL, "
                + "time_value TIME(6) NOT NULL, "
                + "json_value JSONB NOT NULL, "
                + "enum_value TEXT NOT NULL)");
      }

      try (JdbcApplyChangeEventSink sink =
          JdbcApplyChangeEventSink.forTarget(
              JdbcApplyTargetDialect.POSTGRES,
              postgres.getJdbcUrl(),
              postgres.getUsername(),
              postgres.getPassword(),
              4)) {
        sink.appendEvents(List.of(mysqlShapedInsert(tableId, 1L)));
        sink.appendEvents(List.of(mysqlShapedInsert(tableId, 2L)));
        sink.appendEvents(List.of(mysqlShapedUpdate(tableId, 2L)));
      }

      try (Connection connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          Statement statement = connection.createStatement();
          ResultSet resultSet =
              statement.executeQuery(
                  "SELECT id, decimal_value, binary_value, timestamp_value, date_value, time_value, json_value, enum_value "
                      + "FROM public.typed_values ORDER BY id")) {
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getLong("id")).isEqualTo(1L);
        assertThat(resultSet.getBigDecimal("decimal_value")).isEqualByComparingTo("1234567890.12");
        assertThat(resultSet.getBytes("binary_value")).containsExactly(0x12, 0x34);
        assertThat(resultSet.getObject("timestamp_value", OffsetDateTime.class).toInstant())
            .isEqualTo(Instant.parse("2026-03-29T12:34:56Z"));
        assertThat(resultSet.getObject("date_value", LocalDate.class))
            .isEqualTo(LocalDate.parse("2026-03-29"));
        assertThat(resultSet.getObject("time_value", LocalTime.class))
            .isEqualTo(MYSQL_TIME_INSERT);
        assertThat(normalizeJson(resultSet.getString("json_value")))
            .isEqualTo(normalizeJson("{\"tag\":\"mid\",\"value\":123}"));
        assertThat(resultSet.getString("enum_value")).isEqualTo("mid");

        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getLong("id")).isEqualTo(2L);
        assertThat(resultSet.getBigDecimal("decimal_value")).isEqualByComparingTo("2222222222.22");
        assertThat(resultSet.getBytes("binary_value")).containsExactly((byte) 0xAA, 0x01);
        assertThat(resultSet.getObject("timestamp_value", OffsetDateTime.class).toInstant())
            .isEqualTo(Instant.parse("2026-09-09T09:08:07Z"));
        assertThat(resultSet.getObject("date_value", LocalDate.class))
            .isEqualTo(LocalDate.parse("2026-09-09"));
        assertThat(resultSet.getObject("time_value", LocalTime.class))
            .isEqualTo(MYSQL_TIME_UPDATE);
        assertThat(normalizeJson(resultSet.getString("json_value")))
            .isEqualTo(normalizeJson("{\"tag\":\"updated\",\"value\":222}"));
        assertThat(resultSet.getString("enum_value")).isEqualTo("max");

        assertThat(resultSet.next()).isFalse();
      }
    }
  }

  @Test
  void coercesPostgresShapedValuesIntoRepresentativeMySqlTargetTypes() throws Exception {
    assumeDockerIsAvailable();
    TableId tableId = new TableId("appdb", "appdb", "typed_values");

    try (MySQLContainer mysql = SharedJdbcTargetContainers.mysql()) {
      try (Connection connection =
              DriverManager.getConnection(
                  mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
          Statement statement = connection.createStatement()) {
        statement.execute(
            "CREATE TABLE appdb.typed_values ("
                + "id BIGINT PRIMARY KEY, "
                + "uuid_value CHAR(36) NOT NULL, "
                + "xml_value LONGTEXT NOT NULL, "
                + "json_value JSON NOT NULL, "
                + "timestamp_value TIMESTAMP NOT NULL, "
                + "time_value TIME(6) NOT NULL, "
                + "binary_value VARBINARY(255) NOT NULL)");
      }

      try (JdbcApplyChangeEventSink sink =
          JdbcApplyChangeEventSink.forTarget(
              JdbcApplyTargetDialect.MYSQL,
              mysql.getJdbcUrl(),
              mysql.getUsername(),
              mysql.getPassword(),
              4)) {
        sink.appendEvents(List.of(postgresShapedInsert(tableId, 1L)));
        sink.appendEvents(List.of(postgresShapedInsert(tableId, 2L)));
        sink.appendEvents(List.of(postgresShapedUpdate(tableId, 2L)));
      }

      try (Connection connection =
              DriverManager.getConnection(
                  mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
          Statement statement = connection.createStatement()) {
        statement.execute("SET SESSION time_zone = '+00:00'");
        try (ResultSet resultSet =
            statement.executeQuery(
                "SELECT id, uuid_value, xml_value, json_value, timestamp_value, "
                    + "UNIX_TIMESTAMP(timestamp_value) AS timestamp_epoch, time_value, binary_value "
                    + "FROM appdb.typed_values ORDER BY id")) {
          assertThat(resultSet.next()).isTrue();
          assertThat(resultSet.getLong("id")).isEqualTo(1L);
          assertThat(resultSet.getString("uuid_value"))
              .isEqualTo("11111111-1111-1111-1111-111111111111");
          assertThat(resultSet.getString("xml_value")).isEqualTo("<root value=\"123\"/>");
          assertThat(normalizeJson(resultSet.getString("json_value")))
              .isEqualTo(normalizeJson("{\"tag\":\"mid\",\"value\":123}"));
          assertThat(
                  resultSet
                      .getTimestamp(
                          "timestamp_value", Calendar.getInstance(TimeZone.getTimeZone("UTC")))
                      .toInstant())
              .isEqualTo(Instant.parse("2026-03-29T12:34:56Z"));
          assertThat(resultSet.getLong("timestamp_epoch"))
              .isEqualTo(Instant.parse("2026-03-29T12:34:56Z").getEpochSecond());
          assertThat(resultSet.getObject("time_value", LocalTime.class))
              .isEqualTo(POSTGRES_TIMETZ_INSERT);
          assertThat(resultSet.getBytes("binary_value")).containsExactly(0x12, 0x34);

          assertThat(resultSet.next()).isTrue();
          assertThat(resultSet.getLong("id")).isEqualTo(2L);
          assertThat(resultSet.getString("uuid_value"))
              .isEqualTo("22222222-2222-2222-2222-222222222222");
          assertThat(resultSet.getString("xml_value"))
              .isEqualTo("<root value=\"222\" tag=\"updated\"/>");
          assertThat(normalizeJson(resultSet.getString("json_value")))
              .isEqualTo(normalizeJson("{\"tag\":\"updated\",\"value\":222}"));
          assertThat(
                  resultSet
                      .getTimestamp(
                          "timestamp_value", Calendar.getInstance(TimeZone.getTimeZone("UTC")))
                      .toInstant())
              .isEqualTo(Instant.parse("2026-09-09T09:08:07Z"));
          assertThat(resultSet.getLong("timestamp_epoch"))
              .isEqualTo(Instant.parse("2026-09-09T09:08:07Z").getEpochSecond());
          assertThat(resultSet.getObject("time_value", LocalTime.class))
              .isEqualTo(POSTGRES_TIMETZ_UPDATE);
          assertThat(resultSet.getBytes("binary_value")).containsExactly((byte) 0xAA, 0x01);

          assertThat(resultSet.next()).isFalse();
        }
      }
    }
  }

  @Test
  void deletesPostgresEnumPrimaryKeyRowUsingExplicitEnumCast() throws Exception {
    assumeDockerIsAvailable();
    TableId tableId = new TableId("appdb", "public", "enum_pk_target");

    try (PostgreSQLContainer postgres = SharedJdbcTargetContainers.postgres()) {
      try (Connection connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          Statement statement = connection.createStatement()) {
        statement.execute("CREATE TYPE public.target_status AS ENUM ('active', 'pending', 'closed')");
        statement.execute(
            "CREATE TABLE public.enum_pk_target ("
                + "status public.target_status PRIMARY KEY, "
                + "label TEXT NOT NULL)");
      }

      try (JdbcApplyChangeEventSink sink =
          JdbcApplyChangeEventSink.forTarget(
              JdbcApplyTargetDialect.POSTGRES,
              postgres.getJdbcUrl(),
              postgres.getUsername(),
              postgres.getPassword(),
              4)) {
        sink.appendEvents(
            List.of(
                enumRowEvent(tableId, OperationType.INSERT, "active", "row-active", "tx-enum-1"),
                enumRowEvent(tableId, OperationType.INSERT, "pending", "row-pending", "tx-enum-2"),
                enumRowEvent(tableId, OperationType.DELETE, "active", "row-active", "tx-enum-3")));
      }

      try (Connection connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          Statement statement = connection.createStatement();
          ResultSet resultSet =
              statement.executeQuery(
                  "SELECT status::text AS status, label FROM public.enum_pk_target ORDER BY status")) {
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getString("status")).isEqualTo("pending");
        assertThat(resultSet.getString("label")).isEqualTo("row-pending");
        assertThat(resultSet.next()).isFalse();
      }
    }
  }

  @Test
  void preservesBit16BigEndianFixedWidthBinaryFidelityAcrossPostgresAndMySqlTargets()
      throws Exception {
    assumeDockerIsAvailable();
    byte[] bit512 = new byte[] {0x02, 0x00};
    byte[] bitOne = new byte[] {0x00, 0x01};
    byte[] bitZero = new byte[] {0x00, 0x00};

    TableId pgTable = new TableId("appdb", "public", "bit16_target");
    try (PostgreSQLContainer postgres = SharedJdbcTargetContainers.postgres()) {
      try (Connection connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          Statement statement = connection.createStatement()) {
        statement.execute(
            "CREATE TABLE public.bit16_target ("
                + "id BIGINT PRIMARY KEY, "
                + "mask BYTEA NOT NULL)");
      }

      try (JdbcApplyChangeEventSink sink =
          JdbcApplyChangeEventSink.forTarget(
              JdbcApplyTargetDialect.POSTGRES,
              postgres.getJdbcUrl(),
              postgres.getUsername(),
              postgres.getPassword(),
              4)) {
        sink.appendEvents(
            List.of(
                binaryRowEvent(pgTable, 1L, bit512, "tx-pg-bit-1"),
                binaryRowEvent(pgTable, 2L, bitOne, "tx-pg-bit-2"),
                binaryRowEvent(pgTable, 3L, bitZero, "tx-pg-bit-3")));
      }

      try (Connection connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          Statement statement = connection.createStatement();
          ResultSet resultSet =
              statement.executeQuery("SELECT id, mask FROM public.bit16_target ORDER BY id")) {
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getBytes("mask")).containsExactly(bit512);
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getBytes("mask")).containsExactly(bitOne);
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getBytes("mask")).containsExactly(bitZero);
        assertThat(resultSet.next()).isFalse();
      }
    }

    TableId mysqlTable = new TableId("appdb", "appdb", "bit16_target");
    try (MySQLContainer mysql = SharedJdbcTargetContainers.mysql()) {
      try (Connection connection =
              DriverManager.getConnection(
                  mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
          Statement statement = connection.createStatement()) {
        statement.execute(
            "CREATE TABLE appdb.bit16_target ("
                + "id BIGINT PRIMARY KEY, "
                + "mask BIT(16) NOT NULL)");
      }

      try (JdbcApplyChangeEventSink sink =
          JdbcApplyChangeEventSink.forTarget(
              JdbcApplyTargetDialect.MYSQL,
              mysql.getJdbcUrl(),
              mysql.getUsername(),
              mysql.getPassword(),
              4)) {
        sink.appendEvents(
            List.of(
                binaryRowEvent(mysqlTable, 1L, bit512, "tx-my-bit-1"),
                binaryRowEvent(mysqlTable, 2L, bitOne, "tx-my-bit-2"),
                binaryRowEvent(mysqlTable, 3L, bitZero, "tx-my-bit-3")));
      }

      try (Connection connection =
              DriverManager.getConnection(
                  mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
          Statement statement = connection.createStatement();
          ResultSet resultSet =
              statement.executeQuery("SELECT id, mask FROM appdb.bit16_target ORDER BY id")) {
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getBytes("mask")).containsExactly(bit512);
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getBytes("mask")).containsExactly(bitOne);
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getBytes("mask")).containsExactly(bitZero);
        assertThat(resultSet.next()).isFalse();
      }
    }
  }

  @Test
  void dedupesScaleEquivalentBigDecimalPrimaryKeysInSinglePostgresBatch() throws Exception {
    assumeDockerIsAvailable();
    TableId tableId = new TableId("appdb", "public", "numeric_pk_target");

    try (PostgreSQLContainer postgres = SharedJdbcTargetContainers.postgres()) {
      try (Connection connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          Statement statement = connection.createStatement()) {
        statement.execute(
            "CREATE TABLE public.numeric_pk_target ("
                + "amount_key NUMERIC(12, 4) PRIMARY KEY, "
                + "label TEXT NOT NULL)");
      }

      try (JdbcApplyChangeEventSink sink =
          JdbcApplyChangeEventSink.forTarget(
              JdbcApplyTargetDialect.POSTGRES,
              postgres.getJdbcUrl(),
              postgres.getUsername(),
              postgres.getPassword(),
              10)) {
        sink.appendEvents(
            List.of(
                numericPkEvent(tableId, new BigDecimal("1.0"), "first", "tx-num-1"),
                numericPkEvent(tableId, new BigDecimal("1.00"), "second", "tx-num-2"),
                numericPkEvent(
                    tableId, new BigDecimal("1.000"), "final-scale-winner", "tx-num-3")));
      }

      try (Connection connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          Statement statement = connection.createStatement();
          ResultSet resultSet =
              statement.executeQuery(
                  "SELECT amount_key, label FROM public.numeric_pk_target ORDER BY amount_key")) {
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getBigDecimal("amount_key")).isEqualByComparingTo("1.0000");
        assertThat(resultSet.getString("label")).isEqualTo("final-scale-winner");
        assertThat(resultSet.next()).isFalse();
      }
    }
  }

  @Test
  void roundTripsNonUtcDatetimeAndTimestampAcrossPostgresAndMySqlTargets() throws Exception {
    assumeDockerIsAvailable();
    TimeZone previousDefault = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Europe/Berlin"));
    try {
      // 2026-03-29T02:30:00.123456 falls inside the Europe/Berlin spring-forward DST gap.
      LocalDateTime dstGapWallClock = LocalDateTime.parse("2026-03-29T02:30:00.123456");
      Instant summerInstant = Instant.parse("2026-06-15T10:15:30.123456Z");

      TableId pgTable = new TableId("appdb", "public", "temporal_roundtrip");
      try (PostgreSQLContainer postgres = SharedJdbcTargetContainers.postgres()) {
        try (Connection connection =
                DriverManager.getConnection(
                    postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            Statement statement = connection.createStatement()) {
          statement.execute(
              "CREATE TABLE public.temporal_roundtrip ("
                  + "id BIGINT PRIMARY KEY, "
                  + "calendar_date DATE NOT NULL, "
                  + "wall_clock TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL, "
                  + "event_instant TIMESTAMPTZ(6) NOT NULL)");
        }

        try (JdbcApplyChangeEventSink sink =
            JdbcApplyChangeEventSink.forTarget(
                JdbcApplyTargetDialect.POSTGRES,
                postgres.getJdbcUrl(),
                postgres.getUsername(),
                postgres.getPassword(),
                4)) {
          sink.appendEvents(
              List.of(temporalRowEvent(pgTable, 1L, dstGapWallClock, summerInstant, "tx-pg-tz")));
        }

        try (Connection connection =
                DriverManager.getConnection(
                    postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            Statement statement = connection.createStatement();
            ResultSet resultSet =
                statement.executeQuery(
                    "SELECT calendar_date, wall_clock, event_instant FROM public.temporal_roundtrip WHERE id = 1")) {
          assertThat(resultSet.next()).isTrue();
          assertThat(resultSet.getObject("calendar_date", LocalDate.class))
              .isEqualTo(dstGapWallClock.toLocalDate());
          assertThat(resultSet.getObject("wall_clock", LocalDateTime.class))
              .isEqualTo(dstGapWallClock);
          assertThat(resultSet.getObject("event_instant", OffsetDateTime.class).toInstant())
              .isEqualTo(summerInstant);
          assertThat(resultSet.next()).isFalse();
        }
      }

      TableId mysqlTable = new TableId("appdb", "appdb", "temporal_roundtrip");
      try (MySQLContainer mysql = SharedJdbcTargetContainers.mysql()) {
        try (Connection connection =
                DriverManager.getConnection(
                    mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
            Statement statement = connection.createStatement()) {
          statement.execute(
              "CREATE TABLE appdb.temporal_roundtrip ("
                  + "id BIGINT PRIMARY KEY, "
                  + "calendar_date DATE NOT NULL, "
                  + "wall_clock DATETIME(6) NOT NULL, "
                  + "event_instant TIMESTAMP(6) NOT NULL)");
        }

        try (JdbcApplyChangeEventSink sink =
            JdbcApplyChangeEventSink.forTarget(
                JdbcApplyTargetDialect.MYSQL,
                mysql.getJdbcUrl(),
                mysql.getUsername(),
                mysql.getPassword(),
                4)) {
          sink.appendEvents(
              List.of(
                  temporalRowEvent(mysqlTable, 1L, dstGapWallClock, summerInstant, "tx-my-tz")));
        }

        try (Connection connection =
                DriverManager.getConnection(
                    mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
            Statement statement = connection.createStatement()) {
          statement.execute("SET SESSION time_zone = '+00:00'");
          try (ResultSet resultSet =
              statement.executeQuery(
                  "SELECT CAST(calendar_date AS CHAR) AS calendar_date_text, wall_clock, "
                      + "event_instant, FLOOR(UNIX_TIMESTAMP(event_instant)) AS event_epoch "
                      + "FROM appdb.temporal_roundtrip WHERE id = 1")) {
            assertThat(resultSet.next()).isTrue();
            assertThat(resultSet.getString("calendar_date_text"))
                .isEqualTo(dstGapWallClock.toLocalDate().toString());
            assertThat(resultSet.getObject("wall_clock", LocalDateTime.class))
                .isEqualTo(dstGapWallClock);
            assertThat(
                    resultSet
                        .getTimestamp(
                            "event_instant", Calendar.getInstance(TimeZone.getTimeZone("UTC")))
                        .toInstant())
                .isEqualTo(summerInstant);
            assertThat(resultSet.getLong("event_epoch")).isEqualTo(summerInstant.getEpochSecond());
            assertThat(resultSet.next()).isFalse();
          }
        }
      }
    } finally {
      TimeZone.setDefault(previousDefault);
    }
  }

  @Test
  void appliesMismatchedTemporalPairsInUtcUnderNonUtcJvmZoneOnPostgresTarget() throws Exception {
    assumeDockerIsAvailable();
    TimeZone previousDefault = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Europe/Berlin"));
    try {
      // The target session is pinned to UTC, so an Instant stored into TIMESTAMP keeps its UTC
      // wall clock and a LocalDateTime stored into TIMESTAMPTZ is read as a UTC wall clock,
      // whatever the JVM default zone is.
      LocalDateTime wallClock = LocalDateTime.parse("2026-01-20T08:45:12.345678");
      Instant summerInstant = Instant.parse("2026-06-15T10:15:30.123456Z");

      TableId pgTable = new TableId("appdb", "public", "temporal_mismatch");
      try (PostgreSQLContainer postgres = SharedJdbcTargetContainers.postgres()) {
        try (Connection connection =
                DriverManager.getConnection(
                    postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            Statement statement = connection.createStatement()) {
          statement.execute(
              "CREATE TABLE public.temporal_mismatch ("
                  + "id BIGINT PRIMARY KEY, "
                  + "calendar_date DATE NOT NULL, "
                  + "wall_clock TIMESTAMPTZ(6) NOT NULL, "
                  + "event_instant TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL)");
        }

        try (JdbcApplyChangeEventSink sink =
            JdbcApplyChangeEventSink.forTarget(
                JdbcApplyTargetDialect.POSTGRES,
                postgres.getJdbcUrl(),
                postgres.getUsername(),
                postgres.getPassword(),
                4)) {
          sink.appendEvents(
              List.of(temporalRowEvent(pgTable, 1L, wallClock, summerInstant, "tx-pg-mismatch")));
        }

        try (Connection connection =
                DriverManager.getConnection(
                    postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            Statement statement = connection.createStatement();
            ResultSet resultSet =
                statement.executeQuery(
                    "SELECT to_char(wall_clock AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US') "
                        + "AS wall_clock_utc, "
                        + "extract(epoch FROM wall_clock) AS wall_clock_epoch, "
                        + "to_char(event_instant, 'YYYY-MM-DD\"T\"HH24:MI:SS.US') AS event_instant_text "
                        + "FROM public.temporal_mismatch WHERE id = 1")) {
          assertThat(resultSet.next()).isTrue();
          assertThat(resultSet.getString("wall_clock_utc")).isEqualTo(wallClock.toString());
          assertThat(resultSet.getBigDecimal("wall_clock_epoch"))
              .isEqualByComparingTo(new BigDecimal("1768898712.345678"));
          assertThat(resultSet.getString("event_instant_text"))
              .isEqualTo("2026-06-15T10:15:30.123456");
          assertThat(resultSet.next()).isFalse();
        }
      }
    } finally {
      TimeZone.setDefault(previousDefault);
    }
  }

  private static ChangeEvent enumRowEvent(
      TableId tableId, OperationType op, String status, String label, String txId) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("status", status);
    LinkedHashMap<String, Object> row = new LinkedHashMap<>();
    row.put("status", status);
    row.put("label", label);
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        op,
        CaptureOrigin.LOG,
        primaryKey,
        op == OperationType.DELETE ? row : null,
        op == OperationType.DELETE ? null : row,
        new OpaqueSourcePosition("enum:" + txId),
        txId,
        null);
  }

  private static ChangeEvent binaryRowEvent(TableId tableId, long id, byte[] mask, String txId) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("mask", mask);
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("bit:" + txId),
        txId,
        null);
  }

  private static ChangeEvent numericPkEvent(
      TableId tableId, BigDecimal amountKey, String label, String txId) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("amount_key", amountKey);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("amount_key", amountKey);
    afterRow.put("label", label);
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("num:" + txId),
        txId,
        null);
  }

  private static ChangeEvent temporalRowEvent(
      TableId tableId, long id, LocalDateTime wallClock, Instant eventInstant, String txId) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("calendar_date", wallClock.toLocalDate());
    afterRow.put("wall_clock", wallClock);
    afterRow.put("event_instant", eventInstant);
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("temporal:" + txId),
        txId,
        null);
  }

  private static ChangeEvent mysqlShapedInsert(TableId tableId, long id) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("decimal_value", new BigDecimal("1234567890.12"));
    afterRow.put("binary_value", new byte[] {0x12, 0x34});
    afterRow.put("timestamp_value", Instant.parse("2026-03-29T12:34:56Z"));
    afterRow.put("date_value", LocalDate.parse("2026-03-29"));
    afterRow.put("time_value", MYSQL_TIME_INSERT);
    afterRow.put("json_value", "{\"tag\":\"mid\",\"value\":123}");
    afterRow.put("enum_value", "mid");
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("mysql-shaped-insert:" + id),
        "tx-" + id,
        null);
  }

  private static ChangeEvent mysqlShapedUpdate(TableId tableId, long id) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> beforeRow = new LinkedHashMap<>();
    beforeRow.put("id", id);
    beforeRow.put("decimal_value", new BigDecimal("1234567890.12"));
    beforeRow.put("binary_value", new byte[] {0x12, 0x34});
    beforeRow.put("timestamp_value", Instant.parse("2026-03-29T12:34:56Z"));
    beforeRow.put("date_value", LocalDate.parse("2026-03-29"));
    beforeRow.put("time_value", MYSQL_TIME_INSERT);
    beforeRow.put("json_value", "{\"tag\":\"mid\",\"value\":123}");
    beforeRow.put("enum_value", "mid");
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("decimal_value", new BigDecimal("2222222222.22"));
    afterRow.put("binary_value", new byte[] {(byte) 0xAA, 0x01});
    afterRow.put("timestamp_value", Instant.parse("2026-09-09T09:08:07Z"));
    afterRow.put("date_value", LocalDate.parse("2026-09-09"));
    afterRow.put("time_value", MYSQL_TIME_UPDATE);
    afterRow.put("json_value", "{\"tag\":\"updated\",\"value\":222}");
    afterRow.put("enum_value", "max");
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.UPDATE,
        CaptureOrigin.LOG,
        primaryKey,
        beforeRow,
        afterRow,
        new OpaqueSourcePosition("mysql-shaped-update:" + id),
        "tx-" + id,
        null);
  }

  private static ChangeEvent postgresShapedInsert(TableId tableId, long id) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("uuid_value", UUID.fromString("11111111-1111-1111-1111-111111111111"));
    afterRow.put("xml_value", "<root value=\"123\"/>");
    afterRow.put("json_value", "{\"tag\":\"mid\",\"value\":123}");
    afterRow.put("timestamp_value", Instant.parse("2026-03-29T12:34:56Z"));
    afterRow.put("time_value", POSTGRES_TIMETZ_INSERT);
    afterRow.put("binary_value", new byte[] {0x12, 0x34});
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.INSERT,
        CaptureOrigin.LOG,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("postgres-shaped-insert:" + id),
        "tx-" + id,
        null);
  }

  private static ChangeEvent postgresShapedUpdate(TableId tableId, long id) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> beforeRow = new LinkedHashMap<>();
    beforeRow.put("id", id);
    beforeRow.put("uuid_value", UUID.fromString("11111111-1111-1111-1111-111111111111"));
    beforeRow.put("xml_value", "<root value=\"123\"/>");
    beforeRow.put("json_value", "{\"tag\":\"mid\",\"value\":123}");
    beforeRow.put("timestamp_value", Instant.parse("2026-03-29T12:34:56Z"));
    beforeRow.put("time_value", POSTGRES_TIMETZ_INSERT);
    beforeRow.put("binary_value", new byte[] {0x12, 0x34});
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("uuid_value", UUID.fromString("22222222-2222-2222-2222-222222222222"));
    afterRow.put("xml_value", "<root value=\"222\" tag=\"updated\"/>");
    afterRow.put("json_value", "{\"tag\":\"updated\",\"value\":222}");
    afterRow.put("timestamp_value", Instant.parse("2026-09-09T09:08:07Z"));
    afterRow.put("time_value", POSTGRES_TIMETZ_UPDATE);
    afterRow.put("binary_value", new byte[] {(byte) 0xAA, 0x01});
    return ChangeEventTestFixtures.fromRowMaps(
        tableId,
        OperationType.UPDATE,
        CaptureOrigin.LOG,
        primaryKey,
        beforeRow,
        afterRow,
        new OpaqueSourcePosition("postgres-shaped-update:" + id),
        "tx-" + id,
        null);
  }

  private static String normalizeJson(String value) {
    return value.replaceAll("\\s+", "");
  }

}
