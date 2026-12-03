package io.github.aandreakis.dblog.adapter.mysql.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException;
import io.github.aandreakis.dblog.adapter.mysql.MySqlBinlogTransaction;
import io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition;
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
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class MySqlBinlogSessionTests {
  private static final Instant TX_TIME = Instant.parse("2026-03-21T00:00:00Z");

  @Test
  void decodesCommittedUserTableTransactionFromMessageStream() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:1", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "one")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    7L,
                    List.of(new MySqlBinlogMessage.RowChange(row(1L, "one"), row(1L, "two"))),
                    pos(103L),
                    TX_TIME),
                new MySqlBinlogMessage.DeleteRows(
                    7L, List.<Object[]>of(row(1L, "two")), pos(104L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-42", pos(105L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.transactionId()).isEqualTo("uuid:1");
    assertThat(transaction.gtid()).isEqualTo("uuid:1");
    assertThat(transaction.checkpointPosition()).isEqualTo(pos(105L));
    assertThat(transaction.events()).hasSize(3);
    assertThat(transaction.events())
        .extracting(event -> event.operationType().name())
        .containsExactly("INSERT", "UPDATE", "DELETE");
    assertThat(transaction.events())
        .extracting(event -> event.captureOrigin().name())
        .containsOnly("LOG");
    assertThat(transaction.events().get(0).tableId()).isEqualTo(widgetSchema().tableId());
    assertThat(transaction.events().get(0).afterRow().asMap()).containsEntry("id", 1L).containsEntry("name", "one");
    assertThat(transaction.events().get(1).beforeRow().asMap()).containsEntry("name", "one");
    assertThat(transaction.events().get(1).afterRow().asMap()).containsEntry("name", "two");
    assertThat(transaction.events().get(2).beforeRow().asMap()).containsEntry("name", "two");
  }

  @Test
  void acceptsUpdatesWhoseBinaryPrimaryKeyBytesAreUnchanged() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    7L, "appdb", "binary_widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:binary-pk", pos(101L), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    7L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {new byte[] {0x01, 0x02}, "before"},
                            new Object[] {new byte[] {0x01, 0x02}, "after"})),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-binary-pk", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(binaryPrimaryKeySchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().operationType()).isEqualTo(OperationType.UPDATE);
    assertThat((byte[]) transaction.events().getFirst().primaryKey().get("id"))
        .containsExactly(0x01, 0x02);
    assertThat(transaction.events().getFirst().afterRow().get("name")).isEqualTo("after");
  }

  @Test
  void ignoresExtraTableMapColumnsWhenSelectedContractStillMatches() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    7L,
                    "appdb",
                    "widgets",
                    null,
                    null,
                    null,
                    List.of("id", "name", "description"),
                    List.of(0),
                    null,
                    List.of(),
                    pos(100L),
                    TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:extra-column-table-map", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(new Object[] {1L, "one", "ignored by contract"}),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-extra-column-table-map", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().primaryKey().asMap())
        .containsExactlyEntriesOf(java.util.Map.of("id", 1L));
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", "one")
        .doesNotContainKey("description");
  }

  @Test
  void preservesNullableUserColumnValuesWhenDecodingCommittedTransactions() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:nulls", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, null)), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-null", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", null);
  }

  @Test
  void decodesJsonColumnsFromByteArraysIntoJsonText() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "typed_values", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:json", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(
                        new Object[] {
                          1L, "{\"tag\":\"mid\",\"value\":123}".getBytes(StandardCharsets.UTF_8)
                        }),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-json", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(jsonSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("json_value", "{\"tag\":\"mid\",\"value\":123}");
  }

  @Test
  void surfacesMetadataTableUpdatesAsInternalWatermarkAndHeartbeatEvents() throws Exception {
    Instant beat = Instant.parse("2026-03-21T00:01:00Z");
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(99L, "dblog_meta", "watermarks", pos(200L), TX_TIME),
                new MySqlBinlogMessage.TableMap(100L, "dblog_meta", "heartbeats", pos(201L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:2", pos(202L), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null},
                            new Object[] {1L, "test-run", "lw-1"})),
                    pos(203L),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    100L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null},
                            new Object[] {1L, "test-run", Timestamp.from(beat)})),
                    pos(204L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-77", pos(205L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession("test-run", "internal-stream", "mysql-source", List.of(), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(2);
    assertThat(transaction.events().get(0).tableId())
        .isEqualTo(io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata.tableIdFor("mysql-source"));
    assertThat(transaction.events().get(0).operationType()).isEqualTo(OperationType.WATERMARK);
    assertThat(transaction.events().get(0).captureOrigin()).isEqualTo(CaptureOrigin.LOG);
    assertThat(transaction.events().get(0).afterRow().asMap()).containsEntry("token", "lw-1");

    assertThat(transaction.events().get(1).tableId())
        .isEqualTo(io.github.aandreakis.dblog.core.reconcile.HeartbeatMetadata.tableIdFor("mysql-source"));
    assertThat(transaction.events().get(1).operationType()).isEqualTo(OperationType.HEARTBEAT);
    assertThat(transaction.events().get(1).captureOrigin()).isEqualTo(CaptureOrigin.LOG);
    assertThat(transaction.events().get(1).afterRow().asMap())
        .containsEntry("last_beat_at", beat);
  }

  @Test
  void ignoresMetadataEventsFromAnotherRunId() throws Exception {
    Instant beat = Instant.parse("2026-03-21T00:01:00Z");
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(99L, "dblog_meta", "watermarks", pos(200L), TX_TIME),
                new MySqlBinlogMessage.TableMap(100L, "dblog_meta", "heartbeats", pos(201L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:2", pos(202L), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null},
                            new Object[] {1L, "other-run", "lw-1"})),
                    pos(203L),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    100L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null},
                            new Object[] {1L, "other-run", Timestamp.from(beat)})),
                    pos(204L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-77", pos(205L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession("test-run", "internal-stream", "mysql-source", List.of(), stream);

    assertThat(session.readPendingTransaction()).isEmpty();
  }

  @Test
  void failsClosedWhenForeignHeartbeatAppearsOnSameSourceStreamAfterOwnHeartbeat()
      throws Exception {
    Instant ownBeat = Instant.parse("2026-03-21T00:01:00Z");
    Instant foreignBeat = ownBeat.plusSeconds(60);
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(100L, "dblog_meta", "heartbeats", pos(240L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:2c", pos(241L), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    100L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null, null},
                            new Object[] {1L, "test-run", "internal-stream", Timestamp.from(ownBeat)}),
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, "test-run", "internal-stream", Timestamp.from(ownBeat)},
                            new Object[] {1L, "other-run", "internal-stream", Timestamp.from(foreignBeat)})),
                    pos(242L),
                    TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession("test-run", "internal-stream", "mysql-source", List.of(), stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("same source stream");
  }

  @Test
  void buffersTheEntireCommittedTransactionInHeapBeforeEmission() throws Exception {
    // Pins the intentional non-goal in docs/SPEC.md §4: "spill-to-disk or per-batch streaming
    // of very large single transactions" is NOT supported. The adapter session buffers every
    // event of a committed transaction and surfaces them as one output batch. This test
    // characterises that contract so future changes can't silently switch to streaming
    // partial transactions (which would violate at-least-once and break the watermark
    // single-consumer contract).
    int eventCount = 500;
    java.util.List<MySqlBinlogMessage> messages = new java.util.ArrayList<>();
    messages.add(new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME));
    messages.add(new MySqlBinlogMessage.Gtid("uuid:large", pos(101L), TX_TIME));
    for (int i = 0; i < eventCount; i++) {
      messages.add(
          new MySqlBinlogMessage.WriteRows(
              7L,
              java.util.List.<Object[]>of(row((long) (i + 1), "row-" + i)),
              pos(200L + i),
              TX_TIME));
    }
    messages.add(new MySqlBinlogMessage.Commit("xid-large", pos(700L + eventCount), TX_TIME));

    StubStream stream = new StubStream(messages);
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    // Single-batch emission: every event for the committed transaction is present in a single
    // transaction object. The runtime loop later calls `sink.appendEvents(transaction.events())`
    // exactly once for this commit — the adapter never surfaces a partial transaction.
    assertThat(transaction.events()).hasSize(eventCount);
    assertThat(transaction.events())
        .allMatch(event -> event.operationType() == OperationType.INSERT);
    assertThat(transaction.events().get(0).afterRow().asMap()).containsEntry("id", 1L);
    assertThat(transaction.events().get(eventCount - 1).afterRow().asMap())
        .containsEntry("id", (long) eventCount);
    // Checkpoint reflects the COMMIT, not any individual row event.
    assertThat(transaction.checkpointPosition().binlogPosition()).isEqualTo(700L + eventCount);
  }

  @Test
  void failsClosedWhenOwnHeartbeatRunIdAppearsOnUnexpectedSourceStream() throws Exception {
    // The MySQL adapter must refuse to mark its own heartbeat as confirmed if the
    // accompanying source_stream_id does not match the current runtime stream identity.
    // This catches stream-rotation / misconfiguration where the same run_id is somehow
    // observed on a different live stream.
    Instant beat = Instant.parse("2026-03-21T00:05:00Z");
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(100L, "dblog_meta", "heartbeats", pos(300L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:unexpected-stream", pos(301L), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    100L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, null, null, null},
                            new Object[] {1L, "test-run", "unexpected-stream", Timestamp.from(beat)})),
                    pos(302L),
                    TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession("test-run", "internal-stream", "mysql-source", List.of(), stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("unexpected source stream");
  }

  @Test
  void ignoresQueryEventsFromUnrelatedDatabasesAndContinuesStreaming() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query("mysql", "TRUNCATE TABLE time_zone", pos(90L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:1", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "one")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-42", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", "one");
  }

  @Test
  void failsClosedOnUncapturedTableDdlInCapturedDatabaseAsDocumentedLimitation() {
    // MySQL Query events expose only the session default database and raw SQL text. DBLog
    // intentionally avoids DDL parsing, so row/schema-affecting DDL in a captured database is
    // treated as relevant even when the SQL targets an uncaptured table.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "ALTER TABLE `appdb`.`untracked` ADD COLUMN x INT",
                    pos(90L),
                    TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-untracked-ddl", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "after-untracked-ddl")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-after-untracked-ddl", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    Throwable failure = catchThrowable(session::readPendingTransaction);

    assertThat(failure)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("row-state-affecting or schema-affecting DDL")
        .hasMessageContaining("full dump required")
        .hasMessageContaining("ALTER TABLE `appdb`.`untracked`");
  }

  @Test
  void ignoresDblogMetadataBootstrapDdlLeakedIntoBinlogAndContinuesStreaming() throws Exception {
    // DBLog's own CREATE DATABASE/TABLE statements reach the binlog when the bootstrap
    // connection lacks SESSION_VARIABLES_ADMIN. The Query event carries the user's default
    // database (e.g. "appdb") rather than "dblog_meta", so the fast path cannot skip it; the
    // SQL-pattern fallback in shouldIgnoreQuery must. If this test ever regresses, smokeCheck
    // fails closed with "does not yet support DDL/session query decoding".
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "CREATE DATABASE IF NOT EXISTS `dblog_meta`",
                    pos(80L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "CREATE TABLE IF NOT EXISTS `dblog_meta`.`watermarks` (`id` BIGINT PRIMARY KEY, `run_id` VARCHAR(255) NULL, `token` VARCHAR(512) NULL)",
                    pos(81L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "CREATE TABLE IF NOT EXISTS `dblog_meta`.`heartbeats` (`id` BIGINT PRIMARY KEY, `run_id` VARCHAR(255) NULL, `source_stream_id` VARCHAR(255) NULL, `last_beat_at` TIMESTAMP NULL)",
                    pos(82L),
                    TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-ddl", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "one")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-bootstrap", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", "one");
  }

  @Test
  void ignoresDblogMetadataDmlQueryEventsAndContinuesStreaming() throws Exception {
    // Statement-format metadata writes can arrive as Query events with dblog_meta as the
    // default database. These exact DBLog-owned watermark/heartbeat mutations are safe to skip,
    // but arbitrary metadata-database DDL still fails closed in the tests below.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "dblog_meta",
                    "INSERT INTO `dblog_meta`.`watermarks` (`id`, `run_id`, `token`) VALUES (1, NULL, NULL) ON DUPLICATE KEY UPDATE `id` = `id`",
                    pos(80L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "dblog_meta",
                    "UPDATE `dblog_meta`.`watermarks` SET `run_id` = 'test-run', `token` = 'lw-1' WHERE `id` = 1",
                    pos(81L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "dblog_meta",
                    "INSERT INTO `dblog_meta`.`heartbeats` (`id`, `run_id`, `source_stream_id`, `last_beat_at`) VALUES (1, NULL, NULL, NULL) ON DUPLICATE KEY UPDATE `id` = `id`",
                    pos(82L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "dblog_meta",
                    "UPDATE `dblog_meta`.`heartbeats` SET `run_id` = 'test-run', `source_stream_id` = 'internal-stream', `last_beat_at` = '2026-03-21 00:01:00' WHERE `id` = 1",
                    pos(83L),
                    TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-metadata-dml", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "after-metadata-dml")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-after-metadata-dml", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", "after-metadata-dml");
  }

  @Test
  void failsClosedOnUserTableDdlShadowingDblogMetadataNames() throws Exception {
    // The fallback regex must not match user tables whose names contain "dblog_meta" or
    // whose table name is "watermarks" / "heartbeats" under a different schema. A user
    // ALTER/CREATE on such a table should still fail closed because DBLog does not decode
    // generic DDL.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "CREATE TABLE `appdb`.`watermarks` (`id` BIGINT PRIMARY KEY)",
                    pos(80L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-user-ddl", pos(81L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("row-state-affecting or schema-affecting DDL");
  }

  @Test
  void ignoresBenignAdministrativeDdlOnCapturedDatabaseAndContinuesStreaming() throws Exception {
    // Routine operator/DBA activity on the captured database — privilege changes, stored
    // routines, indexes, table maintenance, server housekeeping — arrives in the binlog with
    // databaseName set to the captured database. DBLog must skip these rather than fail
    // closed, otherwise any DBA action kills the runtime.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb", "GRANT SELECT ON `appdb`.* TO 'reporting'@'%'", pos(80L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "REVOKE INSERT ON `appdb`.* FROM 'reporting'@'%'", pos(81L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "CREATE USER 'audit'@'%' IDENTIFIED BY 'secret'", pos(82L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "DROP USER 'old-service'@'%'", pos(83L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb",
                    // Real MySQL binlog CREATE PROCEDURE statements contain embedded
                    // newlines (the server re-emits the parsed body). The allowlist regex
                    // must match across lines.
                    "CREATE DEFINER=`root`@`localhost` PROCEDURE `housekeeping`()\nBEGIN\n  SELECT 1;\nEND",
                    pos(84L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "DROP PROCEDURE IF EXISTS `appdb`.`housekeeping`", pos(85L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "DROP FUNCTION IF EXISTS `appdb`.`my_fn`", pos(86L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "DROP TRIGGER IF EXISTS `appdb`.`my_trigger`", pos(87L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "DROP VIEW IF EXISTS `appdb`.`my_view`", pos(88L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "CREATE UNIQUE INDEX widgets_name_idx ON `appdb`.`widgets` (name)",
                    pos(89L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "DROP INDEX widgets_name_idx ON `appdb`.`widgets`", pos(90L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "ANALYZE TABLE `appdb`.`widgets`", pos(91L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "OPTIMIZE NO_WRITE_TO_BINLOG TABLE `appdb`.`widgets`", pos(92L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "FLUSH PRIVILEGES", pos(93L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "SET @@global.read_only = OFF", pos(94L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-admin-ddl", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "after-admin-ddl")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-after-admin-ddl", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", "after-admin-ddl");
  }

  @Test
  void failsClosedOnTruncateOfCapturedTableWithActionableMessage() throws Exception {
    // TRUNCATE nukes all rows in one shot and MySQL records it as a QUERY event rather than
    // row deletes. Silently skipping would leave the target with rows the source no longer
    // has. DBLog must fail closed so the operator can re-bootstrap.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb", "TRUNCATE TABLE `appdb`.`widgets`", pos(80L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("row-state-affecting or schema-affecting DDL")
        .hasMessageContaining("submit a fresh ALL_TABLES dump")
        .hasMessageContaining("TRUNCATE TABLE");
  }

  @Test
  void failsClosedOnQualifiedCapturedTableDdlWhenDefaultDatabaseIsDblogMeta() {
    // MySQL Query events carry both SQL text and the session default database. A user can run
    // USE dblog_meta and still issue fully qualified DDL against a captured table. The default
    // database alone must not cause DBLog to skip that row-state-affecting statement.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "dblog_meta", "TRUNCATE TABLE `appdb`.`widgets`", pos(80L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("row-state-affecting or schema-affecting DDL")
        .hasMessageContaining("TRUNCATE TABLE");
  }

  @Test
  void failsClosedOnDestructiveMetadataTableDdlWhenDefaultDatabaseIsDblogMeta() {
    List<String> statements =
        List.of(
            "ALTER TABLE `dblog_meta`.`watermarks` ADD COLUMN operator_note TEXT",
            "DROP TABLE `dblog_meta`.`watermarks`",
            "TRUNCATE TABLE `dblog_meta`.`watermarks`",
            "ALTER TABLE `dblog_meta`.`heartbeats` ADD COLUMN operator_note TEXT",
            "DROP TABLE `dblog_meta`.`heartbeats`",
            "TRUNCATE TABLE `dblog_meta`.`heartbeats`");

    for (String statement : statements) {
      StubStream stream =
          new StubStream(
              List.of(new MySqlBinlogMessage.Query("dblog_meta", statement, pos(80L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run",
              "internal-stream",
              "mysql-source",
              List.of(widgetSchema()),
              stream);

      assertThatThrownBy(session::readPendingTransaction)
          .as(statement)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("row-state-affecting or schema-affecting DDL");
    }
  }

  @Test
  void ignoresDblogOwnMetadataDmlWhenItArrivesAsAQueryEventUnderStatementBinlog()
      throws Exception {
    // When binlog_format=STATEMENT, DBLog's own metadata writes arrive as Query events rather
    // than Row events. The session must ignore these (they are DBLog-internal) and continue
    // decoding subsequent user transactions without throwing. Shapes below match the literal
    // SQL generated by JdbcMySqlWatermarkTableHelper and JdbcMySqlHeartbeatTableHelper.
    List<String> dblogGeneratedStatements =
        List.of(
            "INSERT INTO `dblog_meta`.`watermarks` (`id`, `run_id`, `token`) VALUES (?, ?, ?)"
                + " ON DUPLICATE KEY UPDATE `id` = `id`",
            "UPDATE `dblog_meta`.`watermarks` SET `run_id` = ?, `token` = ? WHERE `id` = ?",
            "INSERT INTO `dblog_meta`.`heartbeats`"
                + " (`id`, `run_id`, `source_stream_id`, `last_beat_at`) VALUES (?, ?, ?, ?)"
                + " ON DUPLICATE KEY UPDATE `id` = `id`",
            "UPDATE `dblog_meta`.`heartbeats` SET `last_beat_at` = ? WHERE `id` = ?");

    for (String statement : dblogGeneratedStatements) {
      StubStream stream =
          new StubStream(
              List.of(
                  new MySqlBinlogMessage.Query("dblog_meta", statement, pos(80L), TX_TIME),
                  new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                  new MySqlBinlogMessage.Gtid("uuid:after-meta-dml", pos(101L), TX_TIME),
                  new MySqlBinlogMessage.WriteRows(
                      7L, List.<Object[]>of(row(1L, "post-meta-dml")), pos(102L), TX_TIME),
                  new MySqlBinlogMessage.Commit("xid-post-meta-dml", pos(103L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run",
              "internal-stream",
              "mysql-source",
              List.of(widgetSchema()),
              stream);

      MySqlBinlogTransaction transaction =
          session.readPendingTransaction().orElseThrow(() -> new AssertionError(statement));
      assertThat(transaction.events()).as(statement).hasSize(1);
      assertThat(transaction.events().getFirst().afterRow().asMap())
          .as(statement)
          .containsEntry("id", 1L)
          .containsEntry("name", "post-meta-dml");
    }
  }

  @Test
  void documentsOnlineAddColumnFailsClosedWhileLiveStreaming() throws Exception {
    // MySQL Query events expose raw DDL text before any later TABLE_MAP metadata. Even a pure
    // additive ADD COLUMN on a captured table is not auto-accepted while DBLog is live; the
    // adapter deliberately fails closed instead of parsing DDL and guessing schema continuity.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "ALTER TABLE `appdb`.`widgets` ADD COLUMN description TEXT",
                    pos(80L),
                    TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("row-state-affecting or schema-affecting DDL")
        .hasMessageContaining("ALTER TABLE")
        .hasMessageContaining("ADD COLUMN");
  }

  @Test
  void unsupportedDdlRecoveryMessageAccountsForRestartReplayFromCheckpoint() {
    // Restarting with the same persisted state resumes from the pre-DDL checkpoint and replays
    // this unsupported Query event before the operator can submit a replacement dump. The
    // recovery text must call out the state/reset step explicitly.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "ALTER TABLE `appdb`.`widgets` DROP COLUMN name",
                    pos(80L),
                    TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            stream);

    Throwable failure = catchThrowable(session::readPendingTransaction);

    assertThat(failure)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("persisted runtime state")
        .hasMessageContaining("<state-path>.mv.db")
        .hasMessageContaining("checkpoint")
        .hasMessageContaining("fresh ALL_TABLES dump")
        .hasMessageNotContaining("then restart and submit a fresh ALL_TABLES dump");
  }

  @Test
  void decodesTemporalAndUuidColumnsThroughTheCommittedTransactionPath() throws Exception {
    UUID uuid = UUID.fromString("11111111-1111-1111-1111-111111111111");
    Instant happenedAt = Instant.parse("2026-03-21T10:15:30Z");
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "typed_values", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:typed", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(
                        new Object[] {
                          1L,
                          // The connector builds DATE and TIME as GMT-based epochs (UnixTime.from),
                          // not via Date.valueOf/Time.valueOf, whose JVM-zone convention would
                          // misrepresent the decoder and mask the zone handling these paths
                          // depend on.
                          new java.sql.Date(LocalDate.parse("2026-03-21").toEpochDay() * 86_400_000L),
                          new Time(((10L * 3600) + (15 * 60) + 30) * 1000L),
                          Timestamp.from(happenedAt),
                          uuid.toString()
                        }),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-typed", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(typedScalarSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("event_date", LocalDate.parse("2026-03-21"))
        .containsEntry("event_time", LocalTime.parse("10:15:30"))
        .containsEntry("updated_at", happenedAt)
        .containsEntry("entity_uuid", uuid);
  }

  /**
   * The binlog and the JDBC driver disagree about what {@code java.sql.Time#getTime()} means, and
   * only one of them matches {@code toLocalTime()}.
   *
   * <p>{@code AbstractRowsEventDataDeserializer#deserializeTimeV2} builds the value through {@code
   * UnixTime.from(...)} — a GMT-based epoch — and wraps it in a {@code java.sql.Time}. Reading
   * those millis back with {@code
   * Time#toLocalTime()} reinterprets them in the JVM default zone, so every LOG-origin time-of-day
   * is shifted by the JVM's offset while the chunk path reports the true wall clock. With TIME in
   * the primary key the two capture origins then hash differently and the in-window collision is
   * missed.
   *
   * <p>The sibling temporal test cannot catch this: it builds its fixture with {@code
   * Time.valueOf(...)}, which uses the opposite (JDBC, JVM-zone) convention and cancels the bug
   * out. This test pins a non-UTC default zone because CI runs UTC, where the offset is zero.
   */
  @Test
  void decodesBinlogTemporalValuesIndependentlyOfTheJvmDefaultZone() throws Exception {
    TimeZone originalDefault = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
    try {
      // Exactly what UnixTime.from(1970, 1, 1, 10, 15, 30, 456) produces: a GMT-based epoch.
      Time binlogTimeValue = new Time(((10L * 3600) + (15 * 60) + 30) * 1000L + 456L);
      // deserializeDate builds java.sql.Date from the same GMT-based epoch.
      java.sql.Date binlogDateValue =
          new java.sql.Date(LocalDate.parse("2026-03-21").toEpochDay() * 86_400_000L);
      Instant happenedAt = Instant.parse("2026-03-21T10:15:30Z");
      UUID uuid = UUID.fromString("11111111-1111-1111-1111-111111111111");
      StubStream stream =
          new StubStream(
              List.of(
                  new MySqlBinlogMessage.TableMap(7L, "appdb", "typed_values", pos(100L), TX_TIME),
                  new MySqlBinlogMessage.Gtid("uuid:zone", pos(101L), TX_TIME),
                  new MySqlBinlogMessage.WriteRows(
                      7L,
                      List.<Object[]>of(
                          new Object[] {
                            1L,
                            binlogDateValue,
                            binlogTimeValue,
                            Timestamp.from(happenedAt),
                            uuid.toString()
                          }),
                      pos(102L),
                      TX_TIME),
                  new MySqlBinlogMessage.Commit("xid-zone", pos(103L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(typedScalarSchema()), stream);

      MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

      assertThat(transaction.events().getFirst().afterRow().asMap())
          .containsEntry("event_time", LocalTime.parse("10:15:30.456"))
          .containsEntry("event_date", LocalDate.parse("2026-03-21"));
    } finally {
      TimeZone.setDefault(originalDefault);
    }
  }

  /**
   * MySQL {@code DATE} reaches back to {@code 1000-01-01}, and the connector switches construction
   * strategy at the Gregorian cutover: {@code UnixTime.from} falls back to a GMT {@code
   * GregorianCalendar} for dates before 1582-10-15, which is Julian there. Decoding such an epoch
   * as a proleptic-Gregorian {@code Instant} shifts it forward by the accumulated drift — ten days
   * in the 16th century — in every JVM zone, including UTC. Decode must mirror the connector's own
   * construction across the whole range.
   */
  @Test
  void decodesPreGregorianCutoverBinlogDatesWithoutCalendarDrift() throws Exception {
    java.util.Calendar gmt = java.util.Calendar.getInstance(TimeZone.getTimeZone("GMT"));
    gmt.clear();
    gmt.set(1500, java.util.Calendar.JUNE, 15, 0, 0, 0);
    java.sql.Date binlogDateValue = new java.sql.Date(gmt.getTimeInMillis());

    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "typed_values", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:julian", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(
                        new Object[] {
                          1L,
                          binlogDateValue,
                          new Time(((10L * 3600) + (15 * 60) + 30) * 1000L),
                          Timestamp.from(Instant.parse("2026-03-21T10:15:30Z")),
                          UUID.fromString("11111111-1111-1111-1111-111111111111").toString()
                        }),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-julian", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(typedScalarSchema()), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("event_date", LocalDate.parse("1500-06-15"));
  }

  @Test
  void documentsMysqlDatetimeLivePathLimitation() throws Exception {
    // mysql-binlog-connector-java surfaces MySQL DATETIME(6) row values as a millisecond-precision
    // java.util.Date constructed from a GMT epoch. DBLog decodes it back into a zone-less
    // LocalDateTime matching the chunk reader's neutral representation, while still subject to the
    // connector's millisecond precision ceiling for DATETIME(4..6).
    LocalDateTime sourceWallClockWithMicros = LocalDateTime.parse("2026-04-26T10:55:00.123456");
    LocalDateTime expectedMillisecondWallClock = LocalDateTime.parse("2026-04-26T10:55:00.123");
    Instant binlogEpoch = Instant.parse("2026-04-26T10:55:00.123Z");
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "datetime_values", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:datetime-limit", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(
                        new Object[] {
                          1L, new java.util.Date(binlogEpoch.toEpochMilli())
                        }),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-datetime-limit", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(datetimeSchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    Object occurredAt = transaction.events().getFirst().afterRow().asMap().get("occurred_at");
    assertThat(occurredAt).isEqualTo(expectedMillisecondWallClock);
    assertThat(occurredAt).isNotEqualTo(sourceWallClockWithMicros);
  }

  @Test
  void decodesMysqlDatetimeAsLocalDateTimeAndReconcilesWithChunkSelectInNonUtcZone()
      throws Exception {
    TimeZone originalDefault = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
    try {
      TableSchema schema = datetimePrimaryKeySchema();
      LocalDateTime expectedWallClock = LocalDateTime.parse("2026-04-26T10:55:00.123");
      Instant expectedTimestampInstant = Instant.parse("2026-04-26T10:55:00.123Z");
      java.util.Date binlogDatetime = new java.util.Date(expectedTimestampInstant.toEpochMilli());
      Timestamp binlogTimestamp = Timestamp.from(expectedTimestampInstant);

      StubStream stream =
          new StubStream(
              List.of(
                  new MySqlBinlogMessage.TableMap(
                      7L, "appdb", "datetime_pk_events", pos(100L), TX_TIME),
                  new MySqlBinlogMessage.Gtid("uuid:dt-pk", pos(101L), TX_TIME),
                  new MySqlBinlogMessage.DeleteRows(
                      7L,
                      List.<Object[]>of(
                          new Object[] {binlogDatetime, binlogTimestamp, "stale-snapshot"}),
                      pos(102L),
                      TX_TIME),
                  new MySqlBinlogMessage.Commit("xid-dt-pk", pos(103L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

      MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();
      ChangeEvent logDelete = transaction.events().getFirst();

      assertThat(logDelete.primaryKey().asMap()).containsEntry("occurred_at", expectedWallClock);
      assertThat(logDelete.beforeRow().asMap())
          .containsEntry("occurred_at", expectedWallClock)
          .containsEntry("updated_at", expectedTimestampInstant);

      // Reconcile against a SELECT chunk whose DATETIME PK is a LocalDateTime.
      ImmutableRowImage chunkRow =
          ImmutableRowImage.of(
              java.util.Map.of(
                  "occurred_at", expectedWallClock,
                  "updated_at", expectedTimestampInstant,
                  "payload", "stale-snapshot"));
      Chunk chunk =
          new Chunk(
              "job-dt-pk",
              schema.tableId().displayName(),
              schema,
              null,
              List.of(chunkRow),
              null,
              schema.primaryKeyTupleFor(chunkRow),
              true);
      WatermarkWindow window =
          new WatermarkWindow(new WatermarkToken("lw-1"), new WatermarkToken("hw-1"));
      TableId watermarkTable = WatermarkMetadata.tableIdFor("mysql-source");
      ChangeEvent lowEvent =
          new ChangeEvent(
              watermarkTable,
              OperationType.WATERMARK,
              CaptureOrigin.LOG,
              WatermarkMetadata.singletonPrimaryKey(),
              null,
              ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "lw-1")),
              pos(90L),
              "tx-lw",
              null);
      ChangeEvent highEvent =
          new ChangeEvent(
              watermarkTable,
              OperationType.WATERMARK,
              CaptureOrigin.LOG,
              WatermarkMetadata.singletonPrimaryKey(),
              null,
              ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "hw-1")),
              pos(110L),
              "tx-hw",
              null);

      ReconciliationResult result =
          new WindowReconciler(NoopTap.INSTANCE)
              .reconcile(chunk, window, List.of(lowEvent, logDelete, highEvent));

      assertThat(result.emittedEvents()).containsExactly(logDelete);
    } finally {
      TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void decodesPreGregorianCutoverBinlogDatetimesWithoutCalendarDrift() throws Exception {
    java.util.Calendar gmt = java.util.Calendar.getInstance(TimeZone.getTimeZone("GMT"));
    gmt.clear();
    gmt.set(1500, java.util.Calendar.JUNE, 15, 10, 15, 30);
    gmt.set(java.util.Calendar.MILLISECOND, 456);
    java.util.Date binlogDatetimeValue = new java.util.Date(gmt.getTimeInMillis());

    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "datetime_values", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:dt-julian", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(new Object[] {1L, binlogDatetimeValue}),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-dt-julian", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(datetimeSchema()), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("occurred_at", LocalDateTime.parse("1500-06-15T10:15:30.456"));
  }

  @Test
  void decodesMicrosecondLongTemporalValuesForDatetimeTimestampTimeDatePre1582AndHeartbeat()
      throws Exception {
    TimeZone originalDefault = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
    try {
      TableSchema microSchema =
          TableSchema.create(
              new TableId("mysql-source", "appdb", "micro_events"),
              List.of(
                  new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                  new ColumnDefinition("event_date", "date", NeutralColumnType.DATE, false, true),
                  new ColumnDefinition("event_time", "time(6)", NeutralColumnType.TIME, false, true),
                  new ColumnDefinition(
                      "event_dt", "datetime(6)", NeutralColumnType.TIMESTAMP, false, true),
                  new ColumnDefinition(
                      "event_ts", "timestamp(6)", NeutralColumnType.TIMESTAMP, false, true)),
              TX_TIME);

      // Post-1970 values encoded as DATE_AND_TIME_AS_LONG_MICRO epoch microseconds.
      long postDateMicros =
          LocalDate.parse("2026-01-15").atStartOfDay(java.time.ZoneOffset.UTC).toEpochSecond()
              * 1_000_000L;
      long timeMicros = ((12L * 3600 + 34 * 60 + 56) * 1_000_000L) + 123_456L;
      long postDtMicros =
          Instant.parse("2026-01-15T12:34:56.123456Z").getEpochSecond() * 1_000_000L + 123_456L;
      long postTsMicros =
          Instant.parse("2026-01-15T10:00:00.654321Z").getEpochSecond() * 1_000_000L + 654_321L;

      // Pre-1970 negative epoch with fractional seconds: 1969-12-31T23:59:59.123456.
      // AbstractRowsEventDataDeserializer computes (-1 * 1000 + 123) * 1000 + 456 = -876_544L.
      long pre1970DtMicros = (-1L * 1000L + 123L) * 1000L + 456L;

      // Pre-1582 Julian-Gregorian cutover date + datetime with fractional seconds:
      // 1500-06-15 10:15:30.123456.
      java.util.Calendar pre1582DateCal = java.util.Calendar.getInstance(TimeZone.getTimeZone("GMT"));
      pre1582DateCal.clear();
      pre1582DateCal.set(1500, java.util.Calendar.JUNE, 15, 0, 0, 0);
      long pre1582DateMicros = pre1582DateCal.getTimeInMillis() * 1000L;

      java.util.Calendar pre1582DtCal = java.util.Calendar.getInstance(TimeZone.getTimeZone("GMT"));
      pre1582DtCal.clear();
      pre1582DtCal.set(1500, java.util.Calendar.JUNE, 15, 10, 15, 30);
      pre1582DtCal.set(java.util.Calendar.MILLISECOND, 123);
      long pre1582DtMicros = pre1582DtCal.getTimeInMillis() * 1000L + 456L;

      // Heartbeat TIMESTAMP arriving as Long epoch microseconds.
      long heartbeatMicros =
          Instant.parse("2026-03-21T00:05:00.123456Z").getEpochSecond() * 1_000_000L + 123_456L;

      StubStream stream =
          new StubStream(
              List.of(
                  new MySqlBinlogMessage.TableMap(
                      7L, "appdb", "micro_events", pos(100L), TX_TIME),
                  new MySqlBinlogMessage.TableMap(
                      100L, "dblog_meta", "heartbeats", pos(101L), TX_TIME),
                  new MySqlBinlogMessage.Gtid("uuid:micro-1", pos(102L), TX_TIME),
                  new MySqlBinlogMessage.WriteRows(
                      7L,
                      List.<Object[]>of(
                          new Object[] {1L, postDateMicros, timeMicros, postDtMicros, postTsMicros},
                          new Object[] {
                            2L, pre1582DateMicros, timeMicros, pre1970DtMicros, postTsMicros
                          },
                          new Object[] {
                            3L, pre1582DateMicros, timeMicros, pre1582DtMicros, postTsMicros
                          }),
                      pos(103L),
                      TX_TIME),
                  new MySqlBinlogMessage.UpdateRows(
                      100L,
                      List.of(
                          new MySqlBinlogMessage.RowChange(
                              new Object[] {1L, null, null, null},
                              new Object[] {1L, "test-run", "internal-stream", heartbeatMicros})),
                      pos(104L),
                      TX_TIME),
                  new MySqlBinlogMessage.Commit("xid-micro", pos(105L), TX_TIME)));

      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(microSchema), stream);

      MySqlBinlogTransaction tx = session.readPendingTransaction().orElseThrow();
      assertThat(tx.events()).hasSize(4);

      assertThat(tx.events().get(0).afterRow().asMap())
          .containsEntry("event_date", LocalDate.parse("2026-01-15"))
          .containsEntry("event_time", LocalTime.of(12, 34, 56, 123_456_000))
          .containsEntry("event_dt", LocalDateTime.parse("2026-01-15T12:34:56.123456"))
          .containsEntry("event_ts", Instant.parse("2026-01-15T10:00:00.654321Z"));

      assertThat(tx.events().get(1).afterRow().asMap())
          .containsEntry("event_date", LocalDate.parse("1500-06-15"))
          .containsEntry("event_dt", LocalDateTime.parse("1969-12-31T23:59:59.123456"));

      assertThat(tx.events().get(2).afterRow().asMap())
          .containsEntry("event_date", LocalDate.parse("1500-06-15"))
          .containsEntry("event_dt", LocalDateTime.parse("1500-06-15T10:15:30.123456"));

      assertThat(tx.events().get(3).operationType()).isEqualTo(OperationType.HEARTBEAT);
      assertThat(tx.events().get(3).afterRow().asMap())
          .containsEntry("last_beat_at", Instant.parse("2026-03-21T00:05:00.123456Z"));
    } finally {
      TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void invalidatesSessionAndDiscardsActiveTransactionWhenRowDecodeThrowsRuntimeException()
      throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:poison-1", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(
                        row(1L, "first"),
                        new Object[] {"not-an-integer", "corrupt"},
                        row(2L, "second")),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-poison", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(NumberFormatException.class);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("invalidated")
        .hasCauseInstanceOf(NumberFormatException.class);
  }

  @Test
  void failsClosedOnCrossDatabaseStatementModeDmlTargetingCapturedOrMetadataTables()
      throws Exception {
    List<String> dangerousCrossDbStatements =
        List.of(
            "DELETE FROM appdb.widgets WHERE id = 1",
            "UPDATE `appdb`.`widgets` SET name = 'corrupted' WHERE id = 1",
            "INSERT INTO appdb.widgets (id, name) VALUES (99, 'stmt')",
            "LOAD DATA INFILE '/tmp/rows.csv' INTO TABLE appdb.widgets",
            "DELETE FROM dblog_meta.watermarks WHERE id = 1");
    for (String sql : dangerousCrossDbStatements) {
      StubStream stream =
          new StubStream(
              List.of(new MySqlBinlogMessage.Query("other_db", sql, pos(80L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);
      assertThatThrownBy(session::readPendingTransaction)
          .as("cross-db statement-mode DML must fail closed: %s", sql)
          .isInstanceOf(SourceRequiresFullDumpException.class);
    }

    // Unrelated cross-db DML and benign admin statements targeting captured table stay ignored.
    StubStream benignStream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "other_db", "DELETE FROM other_db.unrelated WHERE id = 1", pos(81L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "other_db", "ANALYZE TABLE appdb.widgets", pos(82L), TX_TIME)));
    MySqlBinlogSession benignSession =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), benignStream);
    assertThat(benignSession.readPendingTransaction()).isEmpty();
  }

  @Test
  void supportsUnsigned32BitXaFormatIdAboveSignedIntMaxValue() throws Exception {
    long unsignedFormatId = 3_000_000_000L;
    int wireFormatId = (int) unsignedFormatId;
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA START X'747831',X''," + unsignedFormatId, pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "xa-u32")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA END X'747831',X''," + unsignedFormatId, pos(103L), TX_TIME),
                new MySqlBinlogMessage.XaPrepare(
                    false,
                    wireFormatId,
                    "tx1".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    new byte[0],
                    pos(104L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA COMMIT X'747831',X''," + unsignedFormatId, pos(105L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    MySqlBinlogTransaction committed = session.readPendingTransaction().orElseThrow();
    assertThat(committed.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap()).containsEntry("id", 1L).containsEntry("name", "xa-u32");
    });

    for (String badFormatIdSql :
        List.of("XA START X'747831',X'',-1", "XA START X'747831',X'',4294967296")) {
      StubStream badStream =
          new StubStream(
              List.of(new MySqlBinlogMessage.Query("appdb", badFormatIdSql, pos(10L), TX_TIME)));
      MySqlBinlogSession badSession =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), badStream);
      assertThatThrownBy(badSession::readPendingTransaction)
          .as("out-of-range XA formatID must fail closed: %s", badFormatIdSql)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("formatID");
    }
  }

  @Test
  void failsClosedOnMetadataUpdateClearingSingletonRowToNullWhileIgnoringBootstrapWrite()
      throws Exception {
    // Bootstrap INSERT (1, NULL, ...) remains ignored for both watermarks and heartbeats.
    StubStream bootstrapWriteStream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    99L, "dblog_meta", "watermarks", pos(100L), TX_TIME),
                new MySqlBinlogMessage.TableMap(
                    100L, "dblog_meta", "heartbeats", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    99L, List.<Object[]>of(new Object[] {1L, null, null}), pos(102L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    100L,
                    List.<Object[]>of(new Object[] {1L, null, null, null}),
                    pos(103L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-boot", pos(104L), TX_TIME)));
    MySqlBinlogSession bootstrapSession =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(), bootstrapWriteStream);
    assertThat(bootstrapSession.readPendingTransaction()).isEmpty();

    // UPDATE clearing watermark singleton row to (1, NULL, NULL) must fail closed.
    StubStream corruptWatermarkUpdate =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    99L, "dblog_meta", "watermarks", pos(200L), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    99L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, "test-run", "lw-1"},
                            new Object[] {1L, null, null})),
                    pos(201L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-bad-wm", pos(202L), TX_TIME)));
    MySqlBinlogSession wmSession =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(), corruptWatermarkUpdate);
    assertThatThrownBy(wmSession::readPendingTransaction)
        .isInstanceOf(io.github.aandreakis.dblog.adapter.api.SourceSchemaUncertaintyException.class);

    // UPDATE clearing heartbeat singleton row to (1, NULL, NULL, NULL) must fail closed.
    StubStream corruptHeartbeatUpdate =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    100L, "dblog_meta", "heartbeats", pos(300L), TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    100L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {1L, "test-run", "internal-stream", Timestamp.from(TX_TIME)},
                            new Object[] {1L, null, null, null})),
                    pos(301L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-bad-hb", pos(302L), TX_TIME)));
    MySqlBinlogSession hbSession =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(), corruptHeartbeatUpdate);
    assertThatThrownBy(hbSession::readPendingTransaction)
        .isInstanceOf(io.github.aandreakis.dblog.adapter.api.SourceSchemaUncertaintyException.class);
  }

  @Test
  void decodesBitNColumnsAsBigEndianFixedWidthBytesAndReconcilesBitPrimaryKeyWithChunkSelect()
      throws Exception {
    TableSchema schema = bitPrimaryKeySchema();
    java.util.BitSet pkBits = new java.util.BitSet();
    pkBits.set(9); // 0x0200 in BIT(16)
    java.util.BitSet flagBits = new java.util.BitSet();
    flagBits.set(0); // 0x0001 in BIT(10)
    java.util.BitSet zeroBits = new java.util.BitSet(); // 0x0000 in BIT(16)

    // Wire TABLE_MAP metadata for BIT(16), BIT(10), BIT(16):
    // bitLength = (meta >> 8) * 8 + (meta & 0xFF)
    byte[] columnTypes = new byte[] {16, 16, 16};
    int[] columnMetadata = new int[] {(2 << 8) | 0, (1 << 8) | 2, (2 << 8) | 0};

    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    7L,
                    "appdb",
                    "bit_widgets",
                    columnTypes,
                    columnMetadata,
                    null,
                    List.of("id", "flags", "zero_bits"),
                    List.of(0),
                    null,
                    List.of(),
                    pos(100L),
                    TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:bit-pk", pos(101L), TX_TIME),
                new MySqlBinlogMessage.DeleteRows(
                    7L,
                    List.<Object[]>of(new Object[] {pkBits, flagBits, zeroBits}),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-bit-pk", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();
    ChangeEvent logDelete = transaction.events().getFirst();

    assertThat((byte[]) logDelete.primaryKey().get("id"))
        .containsExactly((byte) 0x02, (byte) 0x00);
    assertThat((byte[]) logDelete.beforeRow().get("flags"))
        .containsExactly((byte) 0x00, (byte) 0x01);
    assertThat((byte[]) logDelete.beforeRow().get("zero_bits"))
        .containsExactly((byte) 0x00, (byte) 0x00);

    // Reconcile against a SELECT chunk whose Connector/J BIT(16) PK is big-endian {0x02, 0x00}.
    ImmutableRowImage chunkRow =
        ImmutableRowImage.of(
            java.util.Map.of(
                "id", new byte[] {0x02, 0x00},
                "flags", new byte[] {0x00, 0x01},
                "zero_bits", new byte[] {0x00, 0x00}));
    Chunk chunk =
        new Chunk(
            "job-bit-pk",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(chunkRow),
            null,
            schema.primaryKeyTupleFor(chunkRow),
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-bit"), new WatermarkToken("hw-bit"));
    TableId watermarkTable = WatermarkMetadata.tableIdFor("mysql-source");
    ChangeEvent lowEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "lw-bit")),
            pos(90L),
            "tx-lw",
            null);
    ChangeEvent highEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "hw-bit")),
            pos(110L),
            "tx-hw",
            null);

    ReconciliationResult result =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(chunk, window, List.of(lowEvent, logDelete, highEvent));

    assertThat(result.emittedEvents()).containsExactly(logDelete);

    // Also verify schema sourceType bit(n) fallback when TABLE_MAP omits columnTypes/columnMetadata.
    StubStream fallbackStream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "bit_widgets", pos(200L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:bit-fallback", pos(201L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(new Object[] {pkBits, flagBits, zeroBits}),
                    pos(202L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-bit-fallback", pos(203L), TX_TIME)));
    MySqlBinlogSession fallbackSession =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), fallbackStream);
    ChangeEvent fallbackInsert =
        fallbackSession.readPendingTransaction().orElseThrow().events().getFirst();
    assertThat((byte[]) fallbackInsert.afterRow().get("id"))
        .containsExactly((byte) 0x02, (byte) 0x00);
    assertThat((byte[]) fallbackInsert.afterRow().get("flags"))
        .containsExactly((byte) 0x00, (byte) 0x01);
    assertThat((byte[]) fallbackInsert.afterRow().get("zero_bits"))
        .containsExactly((byte) 0x00, (byte) 0x00);
  }

  @Test
  void decodesUnsignedIntegersAcrossAllWidthsAndReconcilesPrimaryKeyWithChunkSelect()
      throws Exception {
    TableSchema schema = unsignedIntegersSchema();
    java.util.BitSet signedness = new java.util.BitSet();
    // Columns 0..4 are unsigned; column 5 (signed_int) is signed.
    signedness.set(0);
    signedness.set(1);
    signedness.set(2);
    signedness.set(3);
    signedness.set(4);
    // MySQL ColumnType codes: LONG=3, LONGLONG=8, TINY=1, SHORT=2, INT24=9, LONG=3
    byte[] columnTypes = new byte[] {3, 8, 1, 2, 9, 3};

    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    7L,
                    "appdb",
                    "unsigned_widgets",
                    columnTypes,
                    new int[6],
                    null,
                    List.of("id", "big_u", "tiny_u", "small_u", "med_u", "signed_i"),
                    List.of(0),
                    signedness,
                    List.of(),
                    pos(100L),
                    TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:unsigned-pk", pos(101L), TX_TIME),
                new MySqlBinlogMessage.DeleteRows(
                    7L,
                    List.<Object[]>of(
                        new Object[] {
                          -1294967296, // INT UNSIGNED 3_000_000_000
                          -1L, // BIGINT UNSIGNED 18446744073709551615
                          -1, // TINYINT UNSIGNED 255
                          -1, // SMALLINT UNSIGNED 65535
                          -1, // MEDIUMINT UNSIGNED 16777215
                          -42 // INT SIGNED -42
                        }),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-unsigned-pk", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();
    ChangeEvent logDelete = transaction.events().getFirst();

    java.math.BigInteger maxUint64 = new java.math.BigInteger("18446744073709551615");
    assertThat(logDelete.primaryKey().asMap()).containsEntry("id", 3_000_000_000L);
    assertThat(logDelete.beforeRow().asMap())
        .containsEntry("id", 3_000_000_000L)
        .containsEntry("big_u", maxUint64)
        .containsEntry("tiny_u", 255L)
        .containsEntry("small_u", 65535L)
        .containsEntry("med_u", 16_777_215L)
        .containsEntry("signed_i", -42L);

    // Reconcile against SELECT chunk holding unsigned 3000000000L PK.
    ImmutableRowImage chunkRow =
        ImmutableRowImage.of(
            java.util.Map.of(
                "id", 3_000_000_000L,
                "big_u", maxUint64,
                "tiny_u", 255L,
                "small_u", 65535L,
                "med_u", 16_777_215L,
                "signed_i", -42L));
    Chunk chunk =
        new Chunk(
            "job-unsigned-pk",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(chunkRow),
            null,
            schema.primaryKeyTupleFor(chunkRow),
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-u"), new WatermarkToken("hw-u"));
    TableId watermarkTable = WatermarkMetadata.tableIdFor("mysql-source");
    ChangeEvent lowEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "lw-u")),
            pos(90L),
            "tx-lw",
            null);
    ChangeEvent highEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "hw-u")),
            pos(110L),
            "tx-hw",
            null);

    ReconciliationResult result =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(chunk, window, List.of(lowEvent, logDelete, highEvent));

    assertThat(result.emittedEvents()).containsExactly(logDelete);

    // Schema fallback when TABLE_MAP signedness is null (e.g. MySQL 5.7 / synthetic TableMap).
    StubStream fallbackStream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "unsigned_widgets", pos(200L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:unsigned-fallback", pos(201L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(
                        new Object[] {-1294967296, Long.MIN_VALUE, -128, -32768, -8388608, -7}),
                    pos(202L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-unsigned-fallback", pos(203L), TX_TIME)));
    MySqlBinlogSession fallbackSession =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), fallbackStream);
    ChangeEvent fallbackInsert =
        fallbackSession.readPendingTransaction().orElseThrow().events().getFirst();
    assertThat(fallbackInsert.afterRow().asMap())
        .containsEntry("id", 3_000_000_000L)
        .containsEntry("big_u", new java.math.BigInteger("9223372036854775808"))
        .containsEntry("tiny_u", 128L)
        .containsEntry("small_u", 32768L)
        .containsEntry("med_u", 8_388_608L)
        .containsEntry("signed_i", -7L);
  }

  @Test
  void decodesEnumAndSetColumnsUsingTableMapWireMetadataAndSchemaFallbackAndReconcilesPrimaryKey()
      throws Exception {
    TableSchema schema = enumAndSetPrimaryKeySchema();
    // Real MySQL wire encoding: ENUM and SET appear as ColumnType.STRING (254 = -2) with
    // columnMetadata high byte = 247 (ENUM) or 248 (SET) and low byte = storage byte length.
    byte[] columnTypes = new byte[] {(byte) 254, (byte) 254, (byte) 254};
    int[] columnMetadata = new int[] {(247 << 8) | 1, (248 << 8) | 1, (247 << 8) | 1};

    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    7L,
                    "appdb",
                    "enum_set_widgets",
                    columnTypes,
                    columnMetadata,
                    null,
                    List.of("status", "perms", "priority"),
                    List.of(0),
                    null,
                    List.of(new String[] {"OPEN", "CLOSED"}, new String[] {"a,b", "it's"}),
                    List.<String[]>of(new String[] {"Read", "Write", "Admin"}),
                    pos(100L),
                    TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:enum-set", pos(101L), TX_TIME),
                new MySqlBinlogMessage.DeleteRows(
                    7L,
                    List.<Object[]>of(new Object[] {1, 5L, 2}),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-enum-set", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();
    ChangeEvent logDelete = transaction.events().getFirst();

    assertThat(logDelete.primaryKey().asMap()).containsEntry("status", "OPEN");
    assertThat(logDelete.beforeRow().asMap())
        .containsEntry("status", "OPEN")
        .containsEntry("perms", "Read,Admin")
        .containsEntry("priority", "it's");

    // Reconcile against SELECT chunk carrying string ENUM primary key "OPEN".
    ImmutableRowImage chunkRow =
        ImmutableRowImage.of(
            java.util.Map.of("status", "OPEN", "perms", "Read,Admin", "priority", "it's"));
    Chunk chunk =
        new Chunk(
            "job-enum-pk",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(chunkRow),
            null,
            schema.primaryKeyTupleFor(chunkRow),
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-e"), new WatermarkToken("hw-e"));
    TableId watermarkTable = WatermarkMetadata.tableIdFor("mysql-source");
    ChangeEvent lowEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "lw-e")),
            pos(90L),
            "tx-lw",
            null);
    ChangeEvent highEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "hw-e")),
            pos(110L),
            "tx-hw",
            null);

    ReconciliationResult result =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(chunk, window, List.of(lowEvent, logDelete, highEvent));

    assertThat(result.emittedEvents()).containsExactly(logDelete);

    // Also verify binlog_row_metadata=MINIMAL fallback (empty enumValues/setValues) including
    // escaped quotes/commas, ordinal 0, and empty SET bitmask 0L.
    StubStream minimalStream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "enum_set_widgets", pos(200L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:enum-minimal", pos(201L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(
                        new Object[] {2, 0L, 1},
                        new Object[] {0, 7L, 2}),
                    pos(202L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-enum-minimal", pos(203L), TX_TIME)));
    MySqlBinlogSession minimalSession =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), minimalStream);
    MySqlBinlogTransaction minimalTx = minimalSession.readPendingTransaction().orElseThrow();
    assertThat(minimalTx.events().get(0).afterRow().asMap())
        .containsEntry("status", "CLOSED")
        .containsEntry("perms", "")
        .containsEntry("priority", "a,b");
    assertThat(minimalTx.events().get(1).afterRow().asMap())
        .containsEntry("status", "")
        .containsEntry("perms", "Read,Write,Admin")
        .containsEntry("priority", "it's");
  }

  @Test
  void failsClosedWhenEnumOrdinalOrSetBitExceedsKnownMetadata() {
    TableSchema schema = enumAndSetPrimaryKeySchema();
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "enum_set_widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:enum-drift", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(new Object[] {99, 1L, 1}), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-enum-drift", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
        .hasMessageContaining("status");

    StubStream setDriftStream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "enum_set_widgets", pos(200L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:set-drift", pos(201L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(new Object[] {1, 1L << 5, 1}), pos(202L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-set-drift", pos(203L), TX_TIME)));
    MySqlBinlogSession setDriftSession =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), setDriftStream);

    assertThatThrownBy(setDriftSession::readPendingTransaction)
        .isInstanceOf(io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
        .hasMessageContaining("perms");
  }

  @Test
  void decodes64thSetMemberWhenSignBitOfLongMaskIsSet() throws Exception {
    String[] members = new String[64];
    for (int i = 0; i < 64; i++) {
      members[i] = "m" + i;
    }
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "wide_set"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("flags", "set", NeutralColumnType.ENUM_STRING, false, false)),
            TX_TIME);
    byte[] columnTypes = new byte[] {8, (byte) 254};
    int[] columnMetadata = new int[] {0, (248 << 8) | 8};
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    7L,
                    "appdb",
                    "wide_set",
                    columnTypes,
                    columnMetadata,
                    null,
                    List.of("id", "flags"),
                    List.of(0),
                    null,
                    List.of(),
                    List.<String[]>of(members),
                    pos(100L),
                    TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:set-64", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(new Object[] {1L, Long.MIN_VALUE | 1L}),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-set-64", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    ChangeEvent event = session.readPendingTransaction().orElseThrow().events().getFirst();
    assertThat(event.afterRow().asMap()).containsEntry("flags", "m0,m63");
  }

  @Test
  void failsClosedOnTruncatedLongAndNegativeEnumOrdinalsAndMalformedEnumOrBareSetFallback() {
    TableSchema schema = enumAndSetPrimaryKeySchema();

    // 1L << 32 truncates to 0 if narrowed with Number#intValue().
    MySqlBinlogSession longOverflowSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.TableMap(
                        7L, "appdb", "enum_set_widgets", pos(100L), TX_TIME),
                    new MySqlBinlogMessage.Gtid("uuid:enum-long-wrap", pos(101L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L, List.<Object[]>of(new Object[] {1L << 32, 1L, 1}), pos(102L), TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-enum-long-wrap", pos(103L), TX_TIME))));
    assertThatThrownBy(longOverflowSession::readPendingTransaction)
        .isInstanceOf(io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
        .hasMessageContaining("status");

    // Negative ordinal must fail closed.
    MySqlBinlogSession negativeOrdinalSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.TableMap(
                        7L, "appdb", "enum_set_widgets", pos(200L), TX_TIME),
                    new MySqlBinlogMessage.Gtid("uuid:enum-neg", pos(201L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L, List.<Object[]>of(new Object[] {-1, 1L, 1}), pos(202L), TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-enum-neg", pos(203L), TX_TIME))));
    assertThatThrownBy(negativeOrdinalSession::readPendingTransaction)
        .isInstanceOf(io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
        .hasMessageContaining("status");

    // Trailing comma in ENUM(...) definition must fail closed rather than partially parsing.
    TableSchema trailingCommaSchema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "bad_enum"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition(
                    "status", "enum('a','b',)", NeutralColumnType.ENUM_STRING, false, false)),
            TX_TIME);
    MySqlBinlogSession trailingCommaSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(trailingCommaSchema),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.TableMap(7L, "appdb", "bad_enum", pos(300L), TX_TIME),
                    new MySqlBinlogMessage.Gtid("uuid:bad-enum", pos(301L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L, List.<Object[]>of(new Object[] {1L, 1}), pos(302L), TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-bad-enum", pos(303L), TX_TIME))));
    assertThatThrownBy(trailingCommaSession::readPendingTransaction)
        .isInstanceOf(io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
        .hasMessageContaining("status");

    // Bare "set" without TableMap.setValues must fail closed on non-zero bitmask.
    TableSchema bareSetSchema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "bare_set"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("flags", "set", NeutralColumnType.ENUM_STRING, false, false)),
            TX_TIME);
    MySqlBinlogSession bareSetSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(bareSetSchema),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.TableMap(7L, "appdb", "bare_set", pos(400L), TX_TIME),
                    new MySqlBinlogMessage.Gtid("uuid:bare-set", pos(401L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L, List.<Object[]>of(new Object[] {1L, 1L}), pos(402L), TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-bare-set", pos(403L), TX_TIME))));
    assertThatThrownBy(bareSetSession::readPendingTransaction)
        .isInstanceOf(io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException.class)
        .hasMessageContaining("flags");
  }

  @Test
  void decodesMixedNonNumericPrefixZerofillPositiveUnsignedAndBigIntUnsignedPrimaryKeyReconcile()
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "mixed_unsigned"),
            List.of(
                new ColumnDefinition("label", "varchar(32)", NeutralColumnType.STRING, false, true),
                new ColumnDefinition(
                    "big_pk", "bigint unsigned", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition(
                    "tiny_u", "tinyint unsigned", NeutralColumnType.INTEGER, false, false),
                new ColumnDefinition(
                    "zf_int", "int zerofill", NeutralColumnType.INTEGER, false, false),
                new ColumnDefinition(
                    "spaced_enum", "enum ('A','B')", NeutralColumnType.ENUM_STRING, false, false),
                new ColumnDefinition(
                    "spaced_set", "set ('X','Y')", NeutralColumnType.ENUM_STRING, false, false)),
            TX_TIME);

    // 1) TABLE_MAP with varchar at index 0 before unsigned numeric columns at indices 1..3.
    java.util.BitSet signedness = new java.util.BitSet();
    signedness.set(1);
    signedness.set(2);
    signedness.set(3);
    byte[] columnTypes = new byte[] {15, 8, 1, 3, (byte) 254, (byte) 254};
    int[] columnMetadata = new int[] {32, 0, 0, 0, (247 << 8) | 1, (248 << 8) | 1};

    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.TableMap(
                        7L,
                        "appdb",
                        "mixed_unsigned",
                        columnTypes,
                        columnMetadata,
                        null,
                        List.of("label", "big_pk", "tiny_u", "zf_int", "spaced_enum", "spaced_set"),
                        List.of(1),
                        signedness,
                        List.of(),
                        List.of(),
                        pos(100L),
                        TX_TIME),
                    new MySqlBinlogMessage.Gtid("uuid:mixed-u", pos(101L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L,
                        List.<Object[]>of(
                            // Positive boundary values stay intact on unsigned columns.
                            new Object[] {"pos", Long.MAX_VALUE, 127, 0, 1, 1L}),
                        pos(102L),
                        TX_TIME),
                    new MySqlBinlogMessage.DeleteRows(
                        7L,
                        List.<Object[]>of(
                            // High-bit BIGINT UNSIGNED PK (2^64 - 1) and spaced enum/set.
                            new Object[] {"max", -1L, 0, -1, 2, 3L}),
                        pos(103L),
                        TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-mixed-u", pos(104L), TX_TIME))));

    MySqlBinlogTransaction tx = session.readPendingTransaction().orElseThrow();
    ChangeEvent insertPos = tx.events().get(0);
    ChangeEvent deleteMax = tx.events().get(1);

    assertThat(insertPos.afterRow().asMap())
        .containsEntry("label", "pos")
        .containsEntry("big_pk", Long.MAX_VALUE)
        .containsEntry("tiny_u", 127L)
        .containsEntry("zf_int", 0L)
        .containsEntry("spaced_enum", "A")
        .containsEntry("spaced_set", "X");

    java.math.BigInteger maxUint64 = new java.math.BigInteger("18446744073709551615");
    assertThat(deleteMax.primaryKey().asMap()).containsEntry("big_pk", maxUint64);
    assertThat(deleteMax.beforeRow().asMap())
        .containsEntry("big_pk", maxUint64)
        .containsEntry("tiny_u", 0L)
        .containsEntry("zf_int", 4_294_967_295L)
        .containsEntry("spaced_enum", "B")
        .containsEntry("spaced_set", "X,Y");

    // Reconcile BIGINT UNSIGNED (> Long.MAX_VALUE) PK against SELECT chunk.
    ImmutableRowImage chunkRow =
        ImmutableRowImage.of(
            java.util.Map.of(
                "label", "max",
                "big_pk", maxUint64,
                "tiny_u", 0L,
                "zf_int", 4_294_967_295L,
                "spaced_enum", "B",
                "spaced_set", "X,Y"));
    Chunk chunk =
        new Chunk(
            "job-uint64-pk",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(chunkRow),
            null,
            schema.primaryKeyTupleFor(chunkRow),
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-64"), new WatermarkToken("hw-64"));
    TableId watermarkTable = WatermarkMetadata.tableIdFor("mysql-source");
    ChangeEvent lowEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "lw-64")),
            pos(90L),
            "tx-lw-64",
            null);
    ChangeEvent highEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "hw-64")),
            pos(110L),
            "tx-hw-64",
            null);
    ReconciliationResult result =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(chunk, window, List.of(lowEvent, deleteMax, highEvent));
    assertThat(result.emittedEvents()).containsExactly(deleteMax);

    // 2) Schema-fallback path (signedness=null, columnTypes=null): zerofill implies unsigned and
    // whitespace before '(' in enum/set sourceType is still recognized.
    MySqlBinlogSession fallbackSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.TableMap(
                        7L, "appdb", "mixed_unsigned", pos(200L), TX_TIME),
                    new MySqlBinlogMessage.Gtid("uuid:mixed-zf", pos(201L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L,
                        List.<Object[]>of(new Object[] {"zf", -1L, -1, -1, 2, 2L}),
                        pos(202L),
                        TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-mixed-zf", pos(203L), TX_TIME))));
    ChangeEvent zfEvent =
        fallbackSession.readPendingTransaction().orElseThrow().events().getFirst();
    assertThat(zfEvent.afterRow().asMap())
        .containsEntry("big_pk", maxUint64)
        .containsEntry("tiny_u", 255L)
        .containsEntry("zf_int", 4_294_967_295L)
        .containsEntry("spaced_enum", "B")
        .containsEntry("spaced_set", "Y");
  }

  @Test
  void skipsUnsupportedNonPrimaryColumnsButPreservesUnsupportedPrimaryKeyValues() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "appdb", "weird_keys", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:unsupported-pk", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(new Object[] {"pk-1", "ignored", "alice"}),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-unsupported-pk", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(unsupportedPrimaryKeySchema()),
            stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().primaryKey().asMap()).containsExactlyEntriesOf(
        java.util.Map.of("weird_id", "pk-1"));
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("weird_id", "pk-1")
        .containsEntry("display_name", "alice")
        .doesNotContainKey("ignored_payload");
  }

  private static TableSchema widgetSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "widgets"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema jsonSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "typed_values"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("json_value", "json", NeutralColumnType.JSON, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  @Test
  void failsClosedOnUnsupportedBinlogEventsBeforeEmittingOrCheckpointingTheTransaction() {
    List<List<String>> cases =
        List.of(
            List.of("TRANSACTION_PAYLOAD", "binlog_transaction_compression"),
            List.of("PARTIAL_UPDATE_ROWS_EVENT", "PARTIAL_JSON"),
            List.of("UNKNOWN", "tagged GTID"),
            List.of("INCIDENT", "missing from the binary log"),
            List.of("EXECUTE_LOAD_QUERY", "binlog_format"));
    for (List<String> unsupportedCase : cases) {
      StubStream stream =
          new StubStream(
              List.of(
                  new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                  new MySqlBinlogMessage.Gtid("uuid:unsupported", pos(101L), TX_TIME),
                  new MySqlBinlogMessage.WriteRows(
                      7L, List.<Object[]>of(row(1L, "before-unsupported")), pos(102L), TX_TIME),
                  new MySqlBinlogMessage.UnsupportedEvent(
                      unsupportedCase.get(0), pos(103L), TX_TIME),
                  new MySqlBinlogMessage.Commit("xid-unsupported", pos(104L), TX_TIME),
                  new MySqlBinlogMessage.Gtid("uuid:later", pos(105L), TX_TIME),
                  new MySqlBinlogMessage.WriteRows(
                      7L, List.<Object[]>of(row(2L, "later")), pos(106L), TX_TIME),
                  new MySqlBinlogMessage.Commit("xid-later", pos(107L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

      Throwable failure = catchThrowable(session::readPendingTransaction);

      assertThat(failure)
          .as("event type %s", unsupportedCase.get(0))
          .isInstanceOf(SourceRequiresFullDumpException.class)
          .hasMessageContaining(unsupportedCase.get(1))
          .hasMessageContaining("full dump required")
          .hasMessageContaining("reset the persisted runtime state/checkpoint")
          .hasMessageContaining("eventType=" + unsupportedCase.get(0))
          .hasMessageContaining(pos(103L).toString());
      assertThat(((SourceRequiresFullDumpException) failure).tableId()).isNull();
      assertThat(
              io.github.aandreakis.dblog.runtime.host.RuntimeFailureClassifier.classifySource(
                  failure))
          .isEqualTo(
              io.github.aandreakis.dblog.runtime.host.RuntimeFailureDisposition
                  .FAIL_HARD_CONTRACT_BREACH);
      // A second read must not step over the unsupported event to the next transaction.
      assertThatThrownBy(session::readPendingTransaction)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("invalidated")
          .hasCause(failure);
    }
  }

  @Test
  void ignoresSavepointInsideTransactionWithoutSplittingTheBufferedEvents() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Gtid("uuid:savepoint", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "BEGIN", pos(101L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "one")), pos(103L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "SAVEPOINT `s1`", pos(104L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "SAVEPOINT s2", pos(105L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(106L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(2L, "two")), pos(107L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-savepoint", pos(108L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.transactionId()).isEqualTo("uuid:savepoint");
    assertThat(transaction.checkpointPosition()).isEqualTo(pos(108L));
    assertThat(transaction.events())
        .extracting(event -> event.afterRow().get("name"))
        .containsExactly("one", "two");
    assertThat(session.readPendingTransaction()).isEmpty();
  }

  @Test
  void ignoresReleaseSavepointInsideTransactionWithoutSplittingTheBufferedEvents()
      throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Gtid("uuid:release-savepoint", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "BEGIN", pos(101L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "one")), pos(103L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "SAVEPOINT s1", pos(104L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "RELEASE SAVEPOINT `s1`", pos(105L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "release savepoint s2", pos(106L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(107L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(2L, "two")), pos(108L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-release-savepoint", pos(109L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.transactionId()).isEqualTo("uuid:release-savepoint");
    assertThat(transaction.checkpointPosition()).isEqualTo(pos(109L));
    assertThat(transaction.events())
        .extracting(event -> event.afterRow().get("name"))
        .containsExactly("one", "two");
    assertThat(session.readPendingTransaction()).isEmpty();
  }

  @Test
  void failsClosedOnRollbackToSavepointWhateverTheDefaultDatabase() {
    List<String> databases = java.util.Arrays.asList("appdb", "other_db", null);
    for (String database : databases) {
      for (String sql : List.of("ROLLBACK TO `s1`", "ROLLBACK WORK TO SAVEPOINT s1")) {
        StubStream stream =
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.Gtid("uuid:rollback-to", pos(100L), TX_TIME),
                    new MySqlBinlogMessage.Query(database, "BEGIN", pos(101L), TX_TIME),
                    new MySqlBinlogMessage.Query(database, sql, pos(102L), TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-rollback-to", pos(103L), TX_TIME)));
        MySqlBinlogSession session =
            new MySqlBinlogSession(
                "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

        assertThatThrownBy(session::readPendingTransaction)
            .as("%s with default database %s", sql, database)
            .isInstanceOf(SourceRequiresFullDumpException.class)
            .hasMessageContaining("full dump required");
      }
    }
  }

  @Test
  void ignoresViewDdlInTheFormTheServerLogsIt() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `v`"
                        + " AS select `appdb`.`widgets`.`id` AS `id` from `appdb`.`widgets`",
                    pos(80L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "CREATE OR REPLACE ALGORITHM=MERGE DEFINER=`root`@`%` SQL SECURITY INVOKER"
                        + " VIEW `v` AS select 1 AS `1`",
                    pos(81L),
                    TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "ALTER ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `v`"
                        + " AS select 2 AS `2`",
                    pos(82L),
                    TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "DROP VIEW IF EXISTS `v`", pos(83L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-views", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "ok")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-after-views", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
  }

  @Test
  void treatsQueryWithoutDefaultDatabaseLikeOneOnAnUncapturedDatabase() throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    null, "CREATE TABLE otherdb.x (id INT PRIMARY KEY)", pos(80L), TX_TIME),
                new MySqlBinlogMessage.Query(null, "DROP TABLE otherdb.x", pos(81L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    null, "CREATE DATABASE otherdb2", pos(82L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-null-db", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "ok")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-after-null-db", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    assertThat(session.readPendingTransaction().orElseThrow().events()).hasSize(1);

    List<String> failClosed =
        List.of(
            "DROP DATABASE appdb",
            "DROP SCHEMA IF EXISTS `dblog_meta`",
            "ALTER TABLE appdb.widgets ADD COLUMN z INT",
            "TRUNCATE TABLE `appdb`.`widgets`",
            "INSERT INTO appdb.widgets VALUES (1, 'statement')");
    for (String sql : failClosed) {
      StubStream failingStream =
          new StubStream(List.of(new MySqlBinlogMessage.Query(null, sql, pos(80L), TX_TIME)));
      MySqlBinlogSession failingSession =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), failingStream);

      assertThatThrownBy(failingSession::readPendingTransaction)
          .as("must fail closed without a default database: %s", sql)
          .isInstanceOf(SourceRequiresFullDumpException.class)
          .hasMessageContaining("full dump required");
    }
  }

  @Test
  void failsClosedOnDropIndexPrimaryOfCapturedTableButIgnoresOrdinaryIndexDdl()
      throws Exception {
    List<MySqlBinlogMessage.Query> failClosed =
        List.of(
            new MySqlBinlogMessage.Query(
                "appdb", "DROP INDEX `PRIMARY` ON `widgets`", pos(80L), TX_TIME),
            new MySqlBinlogMessage.Query(
                "other_db", "DROP INDEX `PRIMARY` ON appdb.widgets", pos(80L), TX_TIME),
            new MySqlBinlogMessage.Query(
                null, "drop index PRIMARY on `appdb`.`widgets` ALGORITHM=INPLACE", pos(80L), TX_TIME));
    for (MySqlBinlogMessage.Query query : failClosed) {
      StubStream stream = new StubStream(List.of(query));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

      assertThatThrownBy(session::readPendingTransaction)
          .as("must fail closed: %s", query.sql())
          .isInstanceOf(SourceRequiresFullDumpException.class)
          .hasMessageContaining("DROP INDEX `PRIMARY`")
          .hasMessageContaining("full dump required");
    }

    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "appdb", "CREATE INDEX idx_name ON widgets (name)", pos(80L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "DROP INDEX `idx_name` ON `widgets`", pos(81L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "DROP INDEX primary_lookup ON widgets", pos(82L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "other_db", "DROP INDEX `PRIMARY` ON `t`", pos(83L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-index-ddl", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "ok")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-after-index-ddl", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    assertThat(session.readPendingTransaction().orElseThrow().events()).hasSize(1);
  }

  @Test
  void documentsThatUnrelatedDdlNamingACapturedTableInAStringLiteralFailsClosed() {
    // Conservative by design: DBLog does not parse SQL, so a captured table name inside a string
    // literal of unrelated DDL is treated as a reference to the captured table.
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "other_db",
                    "CREATE TABLE copy_of_widgets (id INT PRIMARY KEY) COMMENT 'copy of appdb.widgets'",
                    pos(80L),
                    TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(SourceRequiresFullDumpException.class)
        .hasMessageContaining("full dump required");
  }

  @Test
  void padsFixedLengthBinaryValuesToTheirDeclaredLengthAndLeavesVarbinaryAlone()
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "fixed_binary_widgets"),
            List.of(
                new ColumnDefinition("id", "binary(4)", NeutralColumnType.BINARY, true, false),
                new ColumnDefinition("code", "binary(3)", NeutralColumnType.BINARY, false, true),
                new ColumnDefinition(
                    "payload", "varbinary(4)", NeutralColumnType.BINARY, false, true)),
            Instant.parse("2026-03-21T00:00:00Z"));
    byte[] trimmedKey = new byte[] {0x61, 0x62};
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(
                    7L, "appdb", "fixed_binary_widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:binary-n", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(new Object[] {trimmedKey, new byte[] {0x01}, new byte[] {0x01}}),
                    pos(102L),
                    TX_TIME),
                new MySqlBinlogMessage.UpdateRows(
                    7L,
                    List.of(
                        new MySqlBinlogMessage.RowChange(
                            new Object[] {trimmedKey, new byte[] {0x01}, new byte[] {0x01}},
                            new Object[] {trimmedKey, new byte[0], new byte[] {0x02, 0x00}})),
                    pos(103L),
                    TX_TIME),
                new MySqlBinlogMessage.DeleteRows(
                    7L,
                    List.<Object[]>of(
                        new Object[] {trimmedKey, new byte[] {0x01, 0x02, 0x03}, new byte[0]}),
                    pos(104L),
                    TX_TIME),
                new MySqlBinlogMessage.Commit("xid-binary-n", pos(105L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    List<ChangeEvent> events = session.readPendingTransaction().orElseThrow().events();

    ChangeEvent insert = events.get(0);
    ChangeEvent update = events.get(1);
    ChangeEvent delete = events.get(2);
    assertThat((byte[]) insert.primaryKey().get("id")).containsExactly(0x61, 0x62, 0x00, 0x00);
    assertThat((byte[]) insert.afterRow().get("id")).containsExactly(0x61, 0x62, 0x00, 0x00);
    assertThat((byte[]) insert.afterRow().get("code")).containsExactly(0x01, 0x00, 0x00);
    assertThat((byte[]) insert.afterRow().get("payload")).containsExactly(0x01);
    assertThat((byte[]) update.primaryKey().get("id")).containsExactly(0x61, 0x62, 0x00, 0x00);
    assertThat((byte[]) update.beforeRow().get("code")).containsExactly(0x01, 0x00, 0x00);
    assertThat((byte[]) update.afterRow().get("code")).containsExactly(0x00, 0x00, 0x00);
    assertThat((byte[]) update.afterRow().get("payload")).containsExactly(0x02, 0x00);
    assertThat((byte[]) delete.beforeRow().get("code")).containsExactly(0x01, 0x02, 0x03);
    assertThat((byte[]) delete.beforeRow().get("payload")).isEmpty();

    // The chunk SELECT returns all four key bytes; the log delete must hit the same key.
    ImmutableRowImage chunkRow =
        ImmutableRowImage.of(
            java.util.Map.of(
                "id", new byte[] {0x61, 0x62, 0x00, 0x00},
                "code", new byte[] {0x01, 0x02, 0x03},
                "payload", new byte[0]));
    Chunk chunk =
        new Chunk(
            "job-binary-n",
            schema.tableId().displayName(),
            schema,
            null,
            List.of(chunkRow),
            null,
            schema.primaryKeyTupleFor(chunkRow),
            true);
    WatermarkWindow window =
        new WatermarkWindow(new WatermarkToken("lw-bin"), new WatermarkToken("hw-bin"));
    TableId watermarkTable = WatermarkMetadata.tableIdFor("mysql-source");
    ChangeEvent lowEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "lw-bin")),
            pos(90L),
            "tx-lw",
            null);
    ChangeEvent highEvent =
        new ChangeEvent(
            watermarkTable,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            WatermarkMetadata.singletonPrimaryKey(),
            null,
            ImmutableRowImage.of(java.util.Map.of("run_id", "test-run", "token", "hw-bin")),
            pos(110L),
            "tx-hw",
            null);

    ReconciliationResult result =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(chunk, window, List.of(lowEvent, delete, highEvent));

    assertThat(result.emittedEvents()).containsExactly(delete);
  }

  private static TableSchema binaryPrimaryKeySchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "binary_widgets"),
        List.of(
            new ColumnDefinition("id", "varbinary(16)", NeutralColumnType.BINARY, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema typedScalarSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "typed_values"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("event_date", "date", NeutralColumnType.DATE, false, true),
            new ColumnDefinition("event_time", "time", NeutralColumnType.TIME, false, true),
            new ColumnDefinition("updated_at", "timestamp", NeutralColumnType.TIMESTAMP, false, true),
            new ColumnDefinition("entity_uuid", "uuid", NeutralColumnType.UUID, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema datetimeSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "datetime_values"),
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition(
                "occurred_at", "datetime(6)", NeutralColumnType.TIMESTAMP, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema datetimePrimaryKeySchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "datetime_pk_events"),
        List.of(
            new ColumnDefinition(
                "occurred_at", "datetime(3)", NeutralColumnType.TIMESTAMP, true, false),
            new ColumnDefinition(
                "updated_at", "timestamp(3)", NeutralColumnType.TIMESTAMP, false, false),
            new ColumnDefinition("payload", "varchar(64)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema bitPrimaryKeySchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "bit_widgets"),
        List.of(
            new ColumnDefinition("id", "bit(16)", NeutralColumnType.BINARY, true, false),
            new ColumnDefinition("flags", "bit(10)", NeutralColumnType.BINARY, false, false),
            new ColumnDefinition("zero_bits", "bit(16)", NeutralColumnType.BINARY, false, false)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema unsignedIntegersSchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "unsigned_widgets"),
        List.of(
            new ColumnDefinition("id", "int unsigned", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition(
                "big_u", "bigint unsigned", NeutralColumnType.INTEGER, false, false),
            new ColumnDefinition(
                "tiny_u", "tinyint unsigned", NeutralColumnType.INTEGER, false, false),
            new ColumnDefinition(
                "small_u", "smallint unsigned", NeutralColumnType.INTEGER, false, false),
            new ColumnDefinition(
                "med_u", "mediumint unsigned", NeutralColumnType.INTEGER, false, false),
            new ColumnDefinition("signed_i", "int", NeutralColumnType.INTEGER, false, false)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema enumAndSetPrimaryKeySchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "enum_set_widgets"),
        List.of(
            new ColumnDefinition(
                "status", "enum('OPEN','CLOSED')", NeutralColumnType.ENUM_STRING, true, false),
            new ColumnDefinition(
                "perms",
                "set('Read','Write','Admin')",
                NeutralColumnType.ENUM_STRING,
                false,
                false),
            new ColumnDefinition(
                "priority",
                "enum('a,b','it''s')",
                NeutralColumnType.ENUM_STRING,
                false,
                false)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  private static TableSchema unsupportedPrimaryKeySchema() {
    return TableSchema.create(
        new TableId("mysql-source", "appdb", "weird_keys"),
        List.of(
            new ColumnDefinition("weird_id", "opaque", NeutralColumnType.UNSUPPORTED, true, false),
            new ColumnDefinition("ignored_payload", "opaque", NeutralColumnType.UNSUPPORTED, false, true),
            new ColumnDefinition(
                "display_name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-03-21T00:00:00Z"));
  }

  @Test
  void failsClosedOnCommentPrefixedAndInlineCommentedDdlFromUncapturedDefaultDatabase() {
    List<String> ddlStatements =
        List.of(
            "/* pt-osc */ TRUNCATE TABLE appdb.widgets",
            "-- ticket 123\nDROP TABLE `appdb`.`widgets`",
            "# ops cleanup\nALTER TABLE appdb.widgets ADD COLUMN extra INT",
            "/* a */ -- b\n# c\nRENAME TABLE appdb.widgets TO appdb.widgets_old",
            "DROP /* comment */ TABLE appdb.widgets",
            "/*!50000 DROP TABLE appdb.widgets */");

    for (String sql : ddlStatements) {
      StubStream stream =
          new StubStream(List.of(new MySqlBinlogMessage.Query("other_db", sql, pos(80L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

      assertThatThrownBy(session::readPendingTransaction)
          .as("DDL must fail closed: %s", sql)
          .isInstanceOf(SourceRequiresFullDumpException.class)
          .hasMessageContaining("full dump required");
    }
  }

  @Test
  void failsClosedOnDropDatabaseOrSchemaTargetingCapturedOrMetadataDatabase() {
    List<String> dropStatements =
        List.of(
            "DROP DATABASE appdb",
            "DROP DATABASE IF EXISTS `appdb`",
            "DROP SCHEMA `appdb`;",
            "/* maintenance */ DROP DATABASE dblog_meta",
            "-- cleanup\nDROP SCHEMA IF EXISTS dblog_meta");

    for (String sql : dropStatements) {
      StubStream stream =
          new StubStream(List.of(new MySqlBinlogMessage.Query("other_db", sql, pos(80L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

      assertThatThrownBy(session::readPendingTransaction)
          .as("DROP DATABASE must fail closed: %s", sql)
          .isInstanceOf(SourceRequiresFullDumpException.class)
          .hasMessageContaining("full dump required");
    }
  }

  @Test
  void ignoresDropDatabaseTargetingUnrelatedDatabaseAndCommentPrefixedBenignAdminDdl()
      throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "other_db", "DROP DATABASE IF EXISTS `unrelated_db`", pos(79L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "/* ops */ ANALYZE TABLE `appdb`.`widgets`", pos(80L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "-- periodic\nFLUSH PRIVILEGES", pos(81L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "/*!40101 SET NAMES utf8mb4 */", pos(82L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-commented-benign", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "ok")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-commented-benign", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", "ok");
  }

  @Test
  void matchesCaseNormalizedTableKeysUnderLowerCaseTableNames1And2() throws Exception {
    TableSchema mixedCaseSchema =
        TableSchema.create(
            new TableId("mysql-source", "AppDB", "Widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            TX_TIME);

    for (int mode : List.of(1, 2)) {
      StubStream stream =
          new StubStream(
              List.of(
                  new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                  new MySqlBinlogMessage.Gtid("uuid:lctn-" + mode, pos(101L), TX_TIME),
                  new MySqlBinlogMessage.WriteRows(
                      7L, List.<Object[]>of(row(1L, "matched")), pos(102L), TX_TIME),
                  new MySqlBinlogMessage.Commit("xid-lctn-" + mode, pos(103L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(mixedCaseSchema), stream, mode);

      MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

      assertThat(transaction.events()).hasSize(1);
      assertThat(transaction.events().getFirst().tableId()).isEqualTo(mixedCaseSchema.tableId());
      assertThat(transaction.events().getFirst().afterRow().asMap())
          .containsEntry("id", 1L)
          .containsEntry("name", "matched");
    }
  }

  @Test
  void preservesCaseSensitiveTableMatchingUnderLowerCaseTableNames0() throws Exception {
    TableSchema mixedCaseSchema =
        TableSchema.create(
            new TableId("mysql-source", "AppDB", "Widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            TX_TIME);
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.TableMap(7L, "AppDB", "widgets", pos(90L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(99L, "different-table")), pos(91L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-ignored", pos(92L), TX_TIME),
                new MySqlBinlogMessage.TableMap(8L, "AppDB", "Widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    8L, List.<Object[]>of(row(1L, "exact-table")), pos(101L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-matched", pos(102L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(mixedCaseSchema), stream, 0);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", "exact-table");
  }

  @Test
  void rejectsCollidingCapturedTableNamesUnderCaseInsensitiveMode() {
    TableSchema upper =
        TableSchema.create(
            new TableId("mysql-source", "AppDB", "Widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            TX_TIME);
    TableSchema lower =
        TableSchema.create(
            new TableId("mysql-source", "AppDB", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            TX_TIME);

    assertThatThrownBy(
            () ->
                new MySqlBinlogSession(
                    "test-run",
                    "internal-stream",
                    "mysql-source",
                    List.of(upper, lower),
                    new StubStream(List.of()),
                    1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("collide");
  }

  @Test
  void commitsTwoPhaseXaTransactionAcrossInterleavedNormalTransactionWithoutCollision()
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            TX_TIME);
    StubStream stream =
        new StubStream(
            List.of(
                // XA tx 1 prepare phase (hex 'xid1' = 0x78696431)
                new MySqlBinlogMessage.Gtid("uuid:10", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA START X'78696431',X'',1", pos(101L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "xa-row")), pos(103L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA END X'78696431',X'',1", pos(104L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA PREPARE X'78696431',X'',1", pos(105L), TX_TIME),
                // Interleaved non-XA transaction commits first
                new MySqlBinlogMessage.Gtid("uuid:11", pos(200L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query("appdb", "BEGIN", pos(201L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.TableMap(
                    7L, "appdb", "widgets", pos(202L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(2L, "normal-row")), pos(203L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Commit("xid-normal", pos(204L), TX_TIME.plusSeconds(1)),
                // XA tx 1 commits later (using string XID form matching hex 'xid1')
                new MySqlBinlogMessage.Gtid("uuid:12", pos(300L), TX_TIME.plusSeconds(2)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA COMMIT 'xid1'", pos(301L), TX_TIME.plusSeconds(2))));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    MySqlBinlogTransaction firstTx = session.readPendingTransaction().orElseThrow();
    assertThat(firstTx.gtid()).isEqualTo("uuid:11");
    assertThat(firstTx.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap()).containsEntry("id", 2L).containsEntry("name", "normal-row");
    });

    MySqlBinlogTransaction secondTx = session.readPendingTransaction().orElseThrow();
    assertThat(secondTx.gtid()).isEqualTo("uuid:12");
    assertThat(secondTx.checkpointPosition()).isEqualTo(pos(301L));
    assertThat(secondTx.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap()).containsEntry("id", 1L).containsEntry("name", "xa-row");
      assertThat(event.sourcePosition()).isEqualTo(pos(301L));
      assertThat(event.transactionId()).isEqualTo("uuid:12");
    });
    assertThat(session.readPendingTransaction()).isEmpty();
  }

  @Test
  void discardsRolledBackPreparedXaTransactionAndSupportsOnePhaseXaCommit() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            TX_TIME);
    StubStream stream =
        new StubStream(
            List.of(
                // Prepared then rolled back XA tx
                new MySqlBinlogMessage.Gtid("uuid:20", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "XA START 'x-rb','b1',7", pos(101L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(99L, "rolled-back")), pos(103L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "XA END 'x-rb','b1',7", pos(104L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "XA PREPARE 'x-rb','b1',7", pos(105L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:21", pos(110L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "XA ROLLBACK 'x-rb','b1',7", pos(111L), TX_TIME),
                // One-phase XA commit
                new MySqlBinlogMessage.Gtid("uuid:22", pos(200L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query("appdb", "XA START 'x-1p'", pos(201L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(3L, "one-phase")), pos(202L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query("appdb", "XA END 'x-1p'", pos(203L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA COMMIT 'x-1p' ONE PHASE", pos(204L), TX_TIME.plusSeconds(1))));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    MySqlBinlogTransaction committed = session.readPendingTransaction().orElseThrow();
    assertThat(committed.gtid()).isEqualTo("uuid:22");
    assertThat(committed.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap()).containsEntry("id", 3L).containsEntry("name", "one-phase");
    });
    assertThat(session.readPendingTransaction()).isEmpty();
  }

  @Test
  void failsClosedWhenXaCommitArrivesForUnpreparedXidFromBeforeStreamStart() {
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "widgets"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            TX_TIME);
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Gtid("uuid:30", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA COMMIT X'6f6c64',X'',1", pos(101L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(SourceRequiresFullDumpException.class)
        .hasMessageContaining("XA COMMIT");
  }

  @Test
  void handlesBinaryXaPrepareMessagesForBothTwoPhaseAndOnePhaseCommits() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            TX_TIME);
    byte[] xidBytes = "bin-xa".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    byte[] onePhaseBytes = "bin-1p".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Gtid("uuid:40", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "XA START 'bin-xa','',1", pos(101L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(10L, "two-phase-bin")), pos(103L), TX_TIME),
                new MySqlBinlogMessage.Query("appdb", "XA END 'bin-xa','',1", pos(104L), TX_TIME),
                new MySqlBinlogMessage.XaPrepare(false, 1, xidBytes, new byte[0], pos(105L), TX_TIME),
                // One-phase binary XaPrepare interleaved before two-phase XA commits
                new MySqlBinlogMessage.Gtid("uuid:41", pos(200L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA START 'bin-1p'", pos(201L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(11L, "one-phase-bin")), pos(202L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA END 'bin-1p'", pos(203L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.XaPrepare(
                    true, 1, onePhaseBytes, new byte[0], pos(204L), TX_TIME.plusSeconds(1)),
                // Now two-phase XA commits
                new MySqlBinlogMessage.Gtid("uuid:42", pos(300L), TX_TIME.plusSeconds(2)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA COMMIT 'bin-xa'", pos(301L), TX_TIME.plusSeconds(2))));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    MySqlBinlogTransaction onePhaseTx = session.readPendingTransaction().orElseThrow();
    assertThat(onePhaseTx.gtid()).isEqualTo("uuid:41");
    assertThat(onePhaseTx.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap()).containsEntry("id", 11L).containsEntry("name", "one-phase-bin");
    });

    MySqlBinlogTransaction twoPhaseTx = session.readPendingTransaction().orElseThrow();
    assertThat(twoPhaseTx.gtid()).isEqualTo("uuid:42");
    assertThat(twoPhaseTx.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap()).containsEntry("id", 10L).containsEntry("name", "two-phase-bin");
    });
  }

  @Test
  void ignoresEmptyPreparedXaTransactionOnCommitAndAcceptsSemicolonTerminatedOnePhaseXa()
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            TX_TIME);
    StubStream stream =
        new StubStream(
            List.of(
                // Prepared XA touching only an uncaptured table -> 0 captured events
                new MySqlBinlogMessage.Gtid("uuid:50", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query("otherdb", "XA START 'empty-xa'", pos(101L), TX_TIME),
                new MySqlBinlogMessage.TableMap(9L, "otherdb", "ignored_tbl", pos(102L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    9L, List.<Object[]>of(row(99L, "ignored")), pos(103L), TX_TIME),
                new MySqlBinlogMessage.Query("otherdb", "XA END 'empty-xa'", pos(104L), TX_TIME),
                new MySqlBinlogMessage.Query("otherdb", "XA PREPARE 'empty-xa'", pos(105L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:51", pos(110L), TX_TIME),
                new MySqlBinlogMessage.Query("otherdb", "XA COMMIT 'empty-xa'", pos(111L), TX_TIME),
                // Semicolon-terminated one-phase XA commit on captured table
                new MySqlBinlogMessage.Gtid("uuid:52", pos(200L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA START 'semi-1p';", pos(201L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.TableMap(
                    7L, "appdb", "widgets", pos(202L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(5L, "semi-ok")), pos(203L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA END 'semi-1p';", pos(204L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA COMMIT 'semi-1p' ONE PHASE;", pos(205L), TX_TIME.plusSeconds(1))));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(schema), stream);

    MySqlBinlogTransaction committed = session.readPendingTransaction().orElseThrow();
    assertThat(committed.gtid()).isEqualTo("uuid:52");
    assertThat(committed.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap()).containsEntry("id", 5L).containsEntry("name", "semi-ok");
    });
    assertThat(session.readPendingTransaction()).isEmpty();
  }

  @Test
  void failsClosedOnNoSpaceBacktickAndAnsiQuotesDdlFromUncapturedDefaultDatabase() {
    List<String> ddlStatements =
        List.of(
            "DROP DATABASE`appdb`",
            "DROP DATABASE IF EXISTS`appdb`",
            "DROP SCHEMA`appdb`;",
            "DROP DATABASE IF EXISTS`dblog_meta`",
            "TRUNCATE`appdb`.`widgets`",
            "TRUNCATE TABLE`appdb`.`widgets`",
            "ALTER TABLE`appdb`.`widgets` ADD COLUMN x INT",
            "DROP TABLE`appdb`.`widgets`",
            "RENAME TABLE`appdb`.`widgets` TO `appdb`.`widgets_old`",
            "CREATE TABLE`appdb`.`widgets` (id INT)",
            "DROP DATABASE \"appdb\"",
            "DROP DATABASE IF EXISTS\"appdb\"",
            "DROP SCHEMA \"dblog_meta\";",
            "TRUNCATE TABLE \"appdb\".\"widgets\"",
            "TRUNCATE TABLE\"appdb\".\"widgets\"",
            "ALTER TABLE\"appdb\".\"widgets\" ADD COLUMN x INT",
            "DROP TABLE \"appdb\".\"widgets\"");

    for (String sql : ddlStatements) {
      StubStream stream =
          new StubStream(List.of(new MySqlBinlogMessage.Query("other_db", sql, pos(80L), TX_TIME)));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

      assertThatThrownBy(session::readPendingTransaction)
          .as("No-space / ANSI_QUOTES DDL must fail closed: %s", sql)
          .isInstanceOf(SourceRequiresFullDumpException.class)
          .hasMessageContaining("full dump required");
    }
  }

  @Test
  void ignoresNoSpaceBacktickAndAnsiQuotesDropDatabaseTargetingUnrelatedDatabase()
      throws Exception {
    StubStream stream =
        new StubStream(
            List.of(
                new MySqlBinlogMessage.Query(
                    "other_db", "DROP DATABASE IF EXISTS`unrelated_db`", pos(78L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "other_db", "DROP DATABASE \"unrelated_db\"", pos(79L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "other_db", "DROP SCHEMA IF EXISTS\"unrelated_db\";", pos(80L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Gtid("uuid:after-unrelated-drops", pos(101L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(1L, "safe")), pos(102L), TX_TIME),
                new MySqlBinlogMessage.Commit("xid-after-unrelated-drops", pos(103L), TX_TIME)));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    MySqlBinlogTransaction transaction = session.readPendingTransaction().orElseThrow();

    assertThat(transaction.events()).hasSize(1);
    assertThat(transaction.events().getFirst().afterRow().asMap())
        .containsEntry("id", 1L)
        .containsEntry("name", "safe");
  }

  @Test
  void failsClosedOnMidStreamXaPrepareAndOnePhaseCommitAndEndWithoutPrecedingXaStart() {
    List<MySqlBinlogMessage> midStreamMessages =
        List.of(
            new MySqlBinlogMessage.Query("appdb", "XA END 'mid-end'", pos(101L), TX_TIME),
            new MySqlBinlogMessage.Query("appdb", "XA PREPARE 'mid-prep'", pos(101L), TX_TIME),
            new MySqlBinlogMessage.XaPrepare(
                false,
                1,
                "mid-bin-2pc".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                new byte[0],
                pos(101L),
                TX_TIME),
            new MySqlBinlogMessage.XaPrepare(
                true,
                1,
                "mid-bin-1pc".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                new byte[0],
                pos(101L),
                TX_TIME),
            new MySqlBinlogMessage.Query(
                "appdb", "XA COMMIT 'mid-1pc' ONE PHASE", pos(101L), TX_TIME));

    for (MySqlBinlogMessage midStreamMessage : midStreamMessages) {
      StubStream stream =
          new StubStream(
              List.of(
                  new MySqlBinlogMessage.Gtid("uuid:mid-xa", pos(100L), TX_TIME),
                  midStreamMessage));
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

      assertThatThrownBy(session::readPendingTransaction)
          .as("Mid-stream XA event must require full dump: %s", midStreamMessage)
          .isInstanceOf(SourceRequiresFullDumpException.class);
    }
  }

  @Test
  void rejectsMismatchedActiveXaXidsAndNonXaTransactionOverwrite() {
    // Mismatched XA COMMIT ... ONE PHASE while x1 is active
    MySqlBinlogSession onePhaseMismatch =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.Gtid("uuid:m1", pos(100L), TX_TIME),
                    new MySqlBinlogMessage.Query("appdb", "XA START 'x1'", pos(101L), TX_TIME),
                    new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L, List.<Object[]>of(row(1L, "v1")), pos(103L), TX_TIME),
                    new MySqlBinlogMessage.Query(
                        "appdb", "XA COMMIT 'x2' ONE PHASE", pos(104L), TX_TIME))));
    assertThatThrownBy(onePhaseMismatch::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("XA COMMIT");

    // Mismatched two-phase XA COMMIT while x1 is active
    MySqlBinlogSession commitMismatch =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.Gtid("uuid:m2", pos(100L), TX_TIME),
                    new MySqlBinlogMessage.Query("appdb", "XA START 'x1'", pos(101L), TX_TIME),
                    new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L, List.<Object[]>of(row(1L, "v1")), pos(103L), TX_TIME),
                    new MySqlBinlogMessage.Query("appdb", "XA COMMIT 'x2'", pos(104L), TX_TIME))));
    assertThatThrownBy(commitMismatch::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("XA COMMIT");

    // Mismatched XA ROLLBACK while x1 is active
    MySqlBinlogSession rollbackMismatch =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.Gtid("uuid:m3", pos(100L), TX_TIME),
                    new MySqlBinlogMessage.Query("appdb", "XA START 'x1'", pos(101L), TX_TIME),
                    new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L, List.<Object[]>of(row(1L, "v1")), pos(103L), TX_TIME),
                    new MySqlBinlogMessage.Query("appdb", "XA ROLLBACK 'x2'", pos(104L), TX_TIME))));
    assertThatThrownBy(rollbackMismatch::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("XA ROLLBACK");

    // XA START arriving while an uncommitted non-XA transaction already has buffered rows
    MySqlBinlogSession nonXaOverwrite =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.Gtid("uuid:m4", pos(100L), TX_TIME),
                    new MySqlBinlogMessage.Query("appdb", "BEGIN", pos(101L), TX_TIME),
                    new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L, List.<Object[]>of(row(1L, "non-xa")), pos(103L), TX_TIME),
                    new MySqlBinlogMessage.Query("appdb", "XA START 'x1'", pos(104L), TX_TIME))));
    assertThatThrownBy(nonXaOverwrite::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("XA START");
  }

  @Test
  void decodesEscapedAndDoubleQuotedXaXidsAndCommitsConcurrentlyPreparedBranchesOutOfOrder()
      throws Exception {
    byte[] escapedBytes = "a\tb\nc\0d\be\rf\u001Ag".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    StubStream stream =
        new StubStream(
            List.of(
                // Branch 1: single-quoted with \t, \n, \0, \b, \r, \Z escapes; prepared via
                // binary XaPrepare, committed later via X'...' hex literal.
                new MySqlBinlogMessage.Gtid("uuid:xa-multi-1", pos(100L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA START 'a\\tb\\nc\\0d\\be\\rf\\Zg','',1", pos(101L), TX_TIME),
                new MySqlBinlogMessage.TableMap(7L, "appdb", "widgets", pos(102L), TX_TIME),
                new MySqlBinlogMessage.WriteRows(
                    7L, List.<Object[]>of(row(101L, "escaped-branch")), pos(103L), TX_TIME),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA END 'a\\tb\\nc\\0d\\be\\rf\\Zg','',1", pos(104L), TX_TIME),
                new MySqlBinlogMessage.XaPrepare(
                    false, 1, escapedBytes, new byte[0], pos(105L), TX_TIME),
                // Branch 2: double-quoted XID prepared before Branch 1 commits; committed first
                // via single-quoted XID.
                new MySqlBinlogMessage.Gtid("uuid:xa-multi-2", pos(200L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA START \"xid\"\"2\",\"bq\\t1\",2", pos(201L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.WriteRows(
                    7L,
                    List.<Object[]>of(row(202L, "double-quoted-branch")),
                    pos(202L),
                    TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA END \"xid\"\"2\",\"bq\\t1\",2", pos(203L), TX_TIME.plusSeconds(1)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA PREPARE \"xid\"\"2\",\"bq\\t1\",2", pos(204L), TX_TIME.plusSeconds(1)),
                // Commit Branch 2 first
                new MySqlBinlogMessage.Gtid("uuid:xa-commit-2", pos(300L), TX_TIME.plusSeconds(2)),
                new MySqlBinlogMessage.Query(
                    "appdb", "XA COMMIT 'xid\"2','bq\\t1',2", pos(301L), TX_TIME.plusSeconds(2)),
                // Commit Branch 1 second using X'...' hex matching 'a\tb\nc\0d\be\rf\u001Ag'
                new MySqlBinlogMessage.Gtid("uuid:xa-commit-1", pos(400L), TX_TIME.plusSeconds(3)),
                new MySqlBinlogMessage.Query(
                    "appdb",
                    "XA COMMIT X'6109620a63006408650d661a67',X'',1",
                    pos(401L),
                    TX_TIME.plusSeconds(3))));
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run", "internal-stream", "mysql-source", List.of(widgetSchema()), stream);

    MySqlBinlogTransaction firstCommitted = session.readPendingTransaction().orElseThrow();
    assertThat(firstCommitted.gtid()).isEqualTo("uuid:xa-commit-2");
    assertThat(firstCommitted.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap())
          .containsEntry("id", 202L)
          .containsEntry("name", "double-quoted-branch");
    });

    MySqlBinlogTransaction secondCommitted = session.readPendingTransaction().orElseThrow();
    assertThat(secondCommitted.gtid()).isEqualTo("uuid:xa-commit-1");
    assertThat(secondCommitted.events()).singleElement().satisfies(event -> {
      assertThat(event.afterRow().asMap())
          .containsEntry("id", 101L)
          .containsEntry("name", "escaped-branch");
    });
    assertThat(session.readPendingTransaction()).isEmpty();
  }

  @Test
  void rejectsMalformedZeroXHexXaXidLiterals() {
    for (String badSql : List.of("XA START 0x", "XA START 0xZZ", "XA START 0x12ZZ")) {
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run",
              "internal-stream",
              "mysql-source",
              List.of(widgetSchema()),
              new StubStream(
                  List.of(
                      new MySqlBinlogMessage.Gtid("uuid:bad-hex", pos(100L), TX_TIME),
                      new MySqlBinlogMessage.Query("appdb", badSql, pos(101L), TX_TIME))));

      assertThatThrownBy(session::readPendingTransaction)
          .as("Malformed 0x XID literal must throw IllegalStateException: %s", badSql)
          .isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  void failsClosedOnPartialIncludedColumnsAcrossWriteUpdateAndDeleteAndAcceptsFullBitSets()
      throws Exception {
    // Table layout: (0:id [selected], 1:ignored_a [unsupported], 2:b [selected], 3:ignored_c [unsupported])
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "sparse_items"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("ignored_a", "geometry", NeutralColumnType.UNSUPPORTED, false, true),
                new ColumnDefinition("b", "varchar(64)", NeutralColumnType.STRING, false, true),
                new ColumnDefinition("ignored_c", "geometry", NeutralColumnType.UNSUPPORTED, false, true)),
            TX_TIME);
    MySqlBinlogMessage.TableMap tableMap =
        new MySqlBinlogMessage.TableMap(
            7L,
            "appdb",
            "sparse_items",
            new byte[] {8, (byte) 255, 15, (byte) 255},
            new int[] {0, 0, 64, 0},
            null,
            List.of("id", "ignored_a", "b", "ignored_c"),
            List.of(0),
            null,
            List.of(),
            List.of(),
            pos(100L),
            TX_TIME);

    // Case 1: Selected bits 0 & 2 ARE set and row length is 3 == requiredTupleWidth,
    // but unselected bit 1 is omitted (shifting index 2 into ignored_c!). Must fail closed!
    java.util.BitSet shiftedBits = new java.util.BitSet();
    shiftedBits.set(0);
    shiftedBits.set(2);
    shiftedBits.set(3);
    MySqlBinlogSession shiftedSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    tableMap,
                    new MySqlBinlogMessage.WriteRows(
                        7L,
                        List.<Object[]>of(new Object[] {1L, "real-b", "ignored-c"}),
                        shiftedBits,
                        pos(101L),
                        TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-1", pos(102L), TX_TIME))));
    assertThatThrownBy(shiftedSession::readPendingTransaction)
        .isInstanceOf(SourceRequiresFullDumpException.class)
        .hasMessageContaining("binlog_row_image");

    // Case 2: Trailing unselected column bit 3 omitted (MINIMAL/NOBLOB). Must fail closed!
    java.util.BitSet trailingOmitted = new java.util.BitSet();
    trailingOmitted.set(0, 3);
    MySqlBinlogSession trailingSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    tableMap,
                    new MySqlBinlogMessage.DeleteRows(
                        7L,
                        List.<Object[]>of(new Object[] {1L, null, "val-b"}),
                        trailingOmitted,
                        pos(103L),
                        TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-2", pos(104L), TX_TIME))));
    assertThatThrownBy(trailingSession::readPendingTransaction)
        .isInstanceOf(SourceRequiresFullDumpException.class)
        .hasMessageContaining("binlog_row_image");

    // Case 3: Partial before-image on UPDATE_ROWS with full after-image. Must fail closed!
    java.util.BitSet fullBits = new java.util.BitSet();
    fullBits.set(0, 4);
    java.util.BitSet pkOnly = new java.util.BitSet();
    pkOnly.set(0);
    MySqlBinlogSession beforePartialSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    tableMap,
                    new MySqlBinlogMessage.UpdateRows(
                        7L,
                        List.of(
                            new MySqlBinlogMessage.RowChange(
                                new Object[] {1L}, new Object[] {1L, null, "after-b", null})),
                        pkOnly,
                        fullBits,
                        pos(105L),
                        TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-3", pos(106L), TX_TIME))));
    assertThatThrownBy(beforePartialSession::readPendingTransaction)
        .isInstanceOf(SourceRequiresFullDumpException.class)
        .hasMessageContaining("binlog_row_image");

    // Case 4: Full includedColumns {0,1,2,3} decodes cleanly across WRITE, UPDATE, DELETE.
    MySqlBinlogSession fullSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    tableMap,
                    new MySqlBinlogMessage.WriteRows(
                        7L,
                        List.<Object[]>of(new Object[] {1L, null, "v1", null}),
                        fullBits,
                        pos(107L),
                        TX_TIME),
                    new MySqlBinlogMessage.UpdateRows(
                        7L,
                        List.of(
                            new MySqlBinlogMessage.RowChange(
                                new Object[] {1L, null, "v1", null},
                                new Object[] {1L, null, "v2", null})),
                        fullBits,
                        fullBits,
                        pos(108L),
                        TX_TIME),
                    new MySqlBinlogMessage.DeleteRows(
                        7L,
                        List.<Object[]>of(new Object[] {1L, null, "v2", null}),
                        fullBits,
                        pos(109L),
                        TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-4", pos(110L), TX_TIME))));
    MySqlBinlogTransaction fullTx = fullSession.readPendingTransaction().orElseThrow();
    assertThat(fullTx.events()).hasSize(3);
    assertThat(fullTx.events().get(0).afterRow().asMap()).containsEntry("id", 1L).containsEntry("b", "v1");
    assertThat(fullTx.events().get(1).afterRow().asMap()).containsEntry("id", 1L).containsEntry("b", "v2");
    assertThat(fullTx.events().get(2).beforeRow().asMap()).containsEntry("id", 1L).containsEntry("b", "v2");
  }

  @Test
  void failsClosedOnPartialMetadataRowImagesForWatermarksAndHeartbeats() throws Exception {
    MySqlBinlogMessage.TableMap watermarkMap =
        new MySqlBinlogMessage.TableMap(
            90L,
            "dblog_meta",
            "watermarks",
            new byte[] {8, 15, 15},
            new int[] {0, 64, 64},
            null,
            List.of("id", "run_id", "token"),
            List.of(0),
            null,
            List.of(),
            List.of(),
            pos(10L),
            TX_TIME);
    MySqlBinlogMessage.TableMap shortWatermarkMap =
        new MySqlBinlogMessage.TableMap(
            90L,
            "dblog_meta",
            "watermarks",
            new byte[] {8, 15},
            new int[] {0, 64},
            null,
            List.of("id", "run_id"),
            List.of(0),
            null,
            List.of(),
            List.of(),
            pos(10L),
            TX_TIME);
    MySqlBinlogMessage.TableMap heartbeatMap =
        new MySqlBinlogMessage.TableMap(
            91L,
            "dblog_meta",
            "heartbeats",
            new byte[] {8, 15, 15, 15},
            new int[] {0, 64, 64, 64},
            null,
            List.of("id", "run_id", "source_stream_id", "heartbeat_timestamp"),
            List.of(0),
            null,
            List.of(),
            List.of(),
            pos(20L),
            TX_TIME);
    MySqlBinlogMessage.TableMap shortHeartbeatMap =
        new MySqlBinlogMessage.TableMap(
            91L,
            "dblog_meta",
            "heartbeats",
            new byte[] {8, 15},
            new int[] {0, 64},
            null,
            List.of("id", "run_id"),
            List.of(0),
            null,
            List.of(),
            List.of(),
            pos(20L),
            TX_TIME);

    java.util.BitSet wmFull = bitSetOf(0, 1, 2);
    java.util.BitSet hbFull = bitSetOf(0, 1, 2, 3);
    Object[] wmRow = new Object[] {1L, "test-run", "tok-1"};
    Object[] hbRow = new Object[] {1L, "test-run", "internal-stream", "2026-04-12T00:00:00Z"};

    // 1. Watermark WriteRows partial includedColumns
    assertPartialMetadataFails(
        watermarkMap,
        new MySqlBinlogMessage.WriteRows(
            90L, List.<Object[]>of(new Object[] {1L, "tok-1"}), bitSetOf(0, 2), pos(11L), TX_TIME),
        "metadata row omitted column index 1");

    // 2. Watermark UpdateRows partial before-image
    assertPartialMetadataFails(
        watermarkMap,
        new MySqlBinlogMessage.UpdateRows(
            90L,
            List.of(new MySqlBinlogMessage.RowChange(new Object[] {1L, "test-run"}, wmRow)),
            bitSetOf(0, 1),
            wmFull,
            pos(12L),
            TX_TIME),
        "metadata row omitted column index 2");

    // 3. Watermark UpdateRows partial after-image
    assertPartialMetadataFails(
        watermarkMap,
        new MySqlBinlogMessage.UpdateRows(
            90L,
            List.of(new MySqlBinlogMessage.RowChange(wmRow, new Object[] {1L, "tok-2"})),
            wmFull,
            bitSetOf(0, 2),
            pos(13L),
            TX_TIME),
        "metadata row omitted column index 1");

    // 4. Watermark TableMap reporting < 3 columns still enforces minimum 3-column metadata contract
    assertPartialMetadataFails(
        shortWatermarkMap,
        new MySqlBinlogMessage.WriteRows(
            90L,
            List.<Object[]>of(new Object[] {1L, "test-run"}),
            bitSetOf(0, 1),
            pos(14L),
            TX_TIME),
        "metadata row omitted column index 2");

    // 5. Watermark cardinality != rowValues.length reports accurate cardinality mismatch detail
    assertPartialMetadataFails(
        watermarkMap,
        new MySqlBinlogMessage.WriteRows(
            90L, List.<Object[]>of(new Object[] {1L, "test-run"}), wmFull, pos(15L), TX_TIME),
        "cardinality 3 does not match rowValues length 2");

    // 6. Heartbeat WriteRows partial includedColumns
    assertPartialMetadataFails(
        heartbeatMap,
        new MySqlBinlogMessage.WriteRows(
            91L,
            List.<Object[]>of(new Object[] {1L, "test-run", "2026-04-12T00:00:00Z"}),
            bitSetOf(0, 1, 3),
            pos(21L),
            TX_TIME),
        "metadata row omitted column index 2");

    // 7. Heartbeat UpdateRows partial before-image
    assertPartialMetadataFails(
        heartbeatMap,
        new MySqlBinlogMessage.UpdateRows(
            91L,
            List.of(
                new MySqlBinlogMessage.RowChange(
                    new Object[] {1L, "test-run", "internal-stream"}, hbRow)),
            bitSetOf(0, 1, 2),
            hbFull,
            pos(22L),
            TX_TIME),
        "metadata row omitted column index 3");

    // 8. Heartbeat UpdateRows partial after-image
    assertPartialMetadataFails(
        heartbeatMap,
        new MySqlBinlogMessage.UpdateRows(
            91L,
            List.of(
                new MySqlBinlogMessage.RowChange(
                    hbRow, new Object[] {1L, "test-run", "2026-04-12T00:00:01Z"})),
            hbFull,
            bitSetOf(0, 1, 3),
            pos(23L),
            TX_TIME),
        "metadata row omitted column index 2");

    // 9. Heartbeat TableMap reporting < 4 columns still enforces minimum 4-column metadata contract
    assertPartialMetadataFails(
        shortHeartbeatMap,
        new MySqlBinlogMessage.WriteRows(
            91L,
            List.<Object[]>of(new Object[] {1L, "test-run"}),
            bitSetOf(0, 1),
            pos(24L),
            TX_TIME),
        "metadata row omitted column index 2");

    // 10. Full includedColumns on both metadata tables succeed cleanly
    MySqlBinlogSession fullMetadataSession =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            new StubStream(
                List.of(
                    watermarkMap,
                    new MySqlBinlogMessage.UpdateRows(
                        90L,
                        List.of(new MySqlBinlogMessage.RowChange(wmRow, new Object[] {1L, "test-run", "tok-2"})),
                        wmFull,
                        wmFull,
                        pos(30L),
                        TX_TIME),
                    heartbeatMap,
                    new MySqlBinlogMessage.UpdateRows(
                        91L,
                        List.of(
                            new MySqlBinlogMessage.RowChange(
                                hbRow,
                                new Object[] {
                                  1L, "test-run", "internal-stream", "2026-04-12T00:00:05Z"
                                })),
                        hbFull,
                        hbFull,
                        pos(31L),
                        TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-meta-full", pos(32L), TX_TIME))));
    MySqlBinlogTransaction metaTx = fullMetadataSession.readPendingTransaction().orElseThrow();
    assertThat(metaTx.events()).hasSize(2);
    assertThat(metaTx.events().get(0).operationType()).isEqualTo(OperationType.WATERMARK);
    assertThat(metaTx.events().get(1).operationType()).isEqualTo(OperationType.HEARTBEAT);
  }

  private void assertPartialMetadataFails(
      MySqlBinlogMessage.TableMap tableMap,
      MySqlBinlogMessage rowEvent,
      String expectedMessageSnippet) {
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(widgetSchema()),
            new StubStream(
                List.of(
                    tableMap,
                    rowEvent,
                    new MySqlBinlogMessage.Commit("xid-meta-fail", pos(99L), TX_TIME))));
    assertThatThrownBy(session::readPendingTransaction)
        .isInstanceOf(SourceRequiresFullDumpException.class)
        .hasMessageContaining(expectedMessageSnippet);
  }

  private static java.util.BitSet bitSetOf(int... indexes) {
    java.util.BitSet bits = new java.util.BitSet();
    for (int index : indexes) {
      bits.set(index);
    }
    return bits;
  }

  @Test
  void ignoresCreateAndDropTemporaryTableDdlWhileStillFailingClosedOnPersistentTableDdl()
      throws Exception {
    List<String> benignTemporaryStatements =
        List.of(
            "CREATE TEMPORARY TABLE tmp_report (id BIGINT)",
            "CREATE TEMPORARY TABLE IF NOT EXISTS `appdb`.`tmp_report` (id BIGINT)",
            "/* batch-report */ CREATE TEMPORARY TABLE`tmp_report`(id BIGINT)",
            "DROP TEMPORARY TABLE tmp_report",
            "DROP TEMPORARY TABLE IF EXISTS `appdb`.`tmp_report`",
            "/* cleanup */ DROP TEMPORARY TABLE`appdb`.`tmp_report`");
    for (String sql : benignTemporaryStatements) {
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run",
              "internal-stream",
              "mysql-source",
              List.of(widgetSchema()),
              new StubStream(List.of(new MySqlBinlogMessage.Query("appdb", sql, pos(100L), TX_TIME))));
      assertThat(session.readPendingTransaction())
          .as("Temporary table DDL should be ignored: %s", sql)
          .isEmpty();
    }

    List<String> persistentStatements =
        List.of(
            "CREATE TABLE widgets_copy (id BIGINT PRIMARY KEY)",
            "DROP TABLE widgets",
            "DROP TABLE IF EXISTS `appdb`.`widgets`",
            "/* admin */ DROP TABLE `appdb`.`widgets`");
    for (String sql : persistentStatements) {
      MySqlBinlogSession session =
          new MySqlBinlogSession(
              "test-run",
              "internal-stream",
              "mysql-source",
              List.of(widgetSchema()),
              new StubStream(List.of(new MySqlBinlogMessage.Query("appdb", sql, pos(200L), TX_TIME))));
      assertThatThrownBy(session::readPendingTransaction)
          .as("Persistent table DDL must fail closed: %s", sql)
          .isInstanceOf(SourceRequiresFullDumpException.class);
    }
  }

  @Test
  void normalizesMySqlYearZeroFromBinlog1900ToZeroMatchingJdbcChunkReader() throws Exception {
    TableSchema schema =
        TableSchema.create(
            new TableId("mysql-source", "appdb", "yearly_metrics"),
            List.of(
                new ColumnDefinition("yr_pk", "year", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("built_year", "year", NeutralColumnType.INTEGER, false, true),
                new ColumnDefinition("regular_int", "int", NeutralColumnType.INTEGER, false, true),
                new ColumnDefinition(
                    "regular_smallint", "smallint", NeutralColumnType.INTEGER, false, true)),
            TX_TIME);
    // ColumnType.YEAR = 13, LONG (INT) = 3, SHORT (SMALLINT) = 2. mysql-binlog-connector-java
    // decodes YEAR byte 0x00 (MySQL YEAR 0000) as 1900 + 0 = 1900, whereas valid non-zero MySQL
    // YEAR values are 1901..2155 (bytes 1..255). Non-YEAR integers holding 1900 must stay 1900L.
    byte[] columnTypes = new byte[] {13, 13, 3, 2};
    int[] columnMetadata = new int[] {0, 0, 0, 0};
    MySqlBinlogSession session =
        new MySqlBinlogSession(
            "test-run",
            "internal-stream",
            "mysql-source",
            List.of(schema),
            new StubStream(
                List.of(
                    new MySqlBinlogMessage.TableMap(
                        7L,
                        "appdb",
                        "yearly_metrics",
                        columnTypes,
                        columnMetadata,
                        null,
                        List.of("yr_pk", "built_year", "regular_int", "regular_smallint"),
                        List.of(0),
                        null,
                        List.of(),
                        List.of(),
                        pos(100L),
                        TX_TIME),
                    new MySqlBinlogMessage.WriteRows(
                        7L,
                        List.<Object[]>of(
                            new Object[] {1900, 1900, 1900, (short) 1900},
                            new Object[] {1901, 2155, 1900, (short) 1900}),
                        pos(101L),
                        TX_TIME),
                    new MySqlBinlogMessage.Commit("xid-year", pos(102L), TX_TIME))));

    MySqlBinlogTransaction tx = session.readPendingTransaction().orElseThrow();
    assertThat(tx.events()).hasSize(2);
    ChangeEvent zeroYearEvent = tx.events().get(0);
    assertThat(zeroYearEvent.primaryKey().asMap()).containsEntry("yr_pk", 0L);
    assertThat(zeroYearEvent.afterRow().asMap())
        .containsEntry("yr_pk", 0L)
        .containsEntry("built_year", 0L)
        .containsEntry("regular_int", 1900L)
        .containsEntry("regular_smallint", 1900L);

    ChangeEvent validYearsEvent = tx.events().get(1);
    assertThat(validYearsEvent.primaryKey().asMap()).containsEntry("yr_pk", 1901L);
    assertThat(validYearsEvent.afterRow().asMap())
        .containsEntry("yr_pk", 1901L)
        .containsEntry("built_year", 2155L)
        .containsEntry("regular_int", 1900L)
        .containsEntry("regular_smallint", 1900L);

    // Verify PK reconciliation matches SELECT-origin 0L (from JdbcMySqlChunkReader.getInt) against
    // LOG-origin 1900 -> 0L!
    ImmutableRowImage chunkRow =
        ImmutableRowImage.of(
            java.util.Map.of(
                "yr_pk", 0L,
                "built_year", 0L,
                "regular_int", 1900L,
                "regular_smallint", 1900L));
    assertThat(schema.primaryKeyHashFor(chunkRow)).isEqualTo(zeroYearEvent.primaryKeyHash());
  }

  private static Object[] row(long id, String name) {
    return new Object[] {id, name};
  }

  private static MySqlSourcePosition pos(long position) {
    return new MySqlSourcePosition("mysql-bin.000001", position, null);
  }

  private static final class StubStream implements MySqlBinlogStream {
    private final Deque<MySqlBinlogMessage> messages;

    private StubStream(List<MySqlBinlogMessage> messages) {
      this.messages = new ArrayDeque<>(messages);
    }

    @Override
    public Optional<MySqlBinlogMessage> readMessage() throws SQLException {
      return Optional.ofNullable(messages.pollFirst());
    }

    @Override
    public void close() {}
  }
}
