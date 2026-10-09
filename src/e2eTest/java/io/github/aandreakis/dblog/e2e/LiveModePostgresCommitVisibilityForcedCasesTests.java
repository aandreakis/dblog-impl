package io.github.aandreakis.dblog.e2e;

import static io.github.aandreakis.dblog.testsupport.DockerAvailabilityGate.assumeDockerIsAvailable;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceAdapter;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestState;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.runtime.bootstrap.DbLogApplication;
import io.github.aandreakis.dblog.runtime.bootstrap.DbLogApplication.ControlPlaneEventCaptureOptions;
import io.github.aandreakis.dblog.runtime.bootstrap.RelationalRuntimeStack;
import io.github.aandreakis.dblog.runtime.loop.RuntimeRequestPump;
import io.github.aandreakis.dblog.sink.api.ChangeEventSink;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.testsupport.LivePostgresTestContainers;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Forced commit-visibility cases around runtime lifecycle and transaction shapes.
 *
 * <p>Same forcing as {@link LiveModePostgresCommitVisibilityGapTests}: a writer commits with
 * {@code synchronous_commit = on} while {@code synchronous_standby_names} names a standby that does
 * not exist, so its commit record is flushed (and logically decodable) while new snapshots still
 * see it in progress. DBLog's role commits with {@code synchronous_commit = local}, so its own
 * watermark, heartbeat and capture writes never wait.
 *
 * <p>Every case runs DBLog's production loop ({@code RuntimeRequestPump.runUntilStopped}) on its own
 * thread and asserts:
 *
 * <ul>
 *   <li>the dump does not finish while the hold lasts (sampled for {@link #HOLD_OBSERVATION});
 *   <li>after the release the dump finishes and the emitted stream for {@code public.customers},
 *       replayed in sink order, equals the source table;
 *   <li>no chunk row for a key is emitted after a log event for that key with a different value
 *       (every case changes each key at most once while DBLog runs, so any differing chunk row
 *       after the log event is older than it).
 * </ul>
 *
 * <p>The class owns its PostgreSQL container, bound to 127.0.0.1 and started with {@code
 * max_prepared_transactions=10}, so the server and role settings changed here never reach the
 * shared e2e containers.
 */
@Tag("integration-docker")
class LiveModePostgresCommitVisibilityForcedCasesTests {
  private static final TableId TABLE_ID = new TableId("appdb", "public", "customers");
  private static final TableId TRAFFIC_TABLE_ID = new TableId("appdb", "public", "traffic");
  private static final String ABSENT_STANDBY = "dblog_absent_standby";
  private static final String PREPARED_GID = "dblog_visibility_gx";
  private static final String UPDATE_5 =
      "UPDATE public.customers SET name = 'customer-5-v2' WHERE id = 5";
  private static final Duration HOLD_OBSERVATION = Duration.ofSeconds(5);
  private static final Duration BASELINE_TIMEOUT = Duration.ofSeconds(60);
  private static final Duration AFTER_RELEASE_TIMEOUT = Duration.ofSeconds(90);
  private static final Duration CONVERGENCE_TIMEOUT = Duration.ofSeconds(30);
  private static final Duration LOG_EVENT_TIMEOUT = Duration.ofSeconds(30);

  private static PostgreSQLContainer source;
  private static int caseCounter;

  /** Number of the running case; the cases of this class run one at a time. */
  private static int caseNumber;

  @TempDir Path tempDir;

  @BeforeAll
  static void startSource() throws Exception {
    assumeDockerIsAvailable();
    source =
        LivePostgresTestContainers.newContainer(
            DockerImageName.parse(LivePostgresTestContainers.DEFAULT_IMAGE),
            "16",
            "16",
            "-c",
            "max_prepared_transactions=10");
    source.setPortBindings(List.of("127.0.0.1:" + freeLoopbackPort() + ":5432"));
    source.start();
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      PostgresLiveE2eSupport.createRuntimeRole(source, statement);
      statement.execute(
          "ALTER ROLE " + PostgresLiveE2eSupport.RUNTIME_USERNAME + " SET synchronous_commit = local");
      try (ResultSet version = statement.executeQuery("SELECT version()")) {
        version.next();
        System.out.println("[visibility-forced] source server: " + version.getString(1));
      }
    }
  }

  @AfterAll
  static void stopSource() {
    if (source != null) {
      source.stop();
    }
  }

  @BeforeEach
  void resetSource() throws Exception {
    caseNumber = ++caseCounter;
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      releaseHold(statement);
      rollbackPreparedTransactions(statement);
      // Leftovers of an earlier failed case would block the DROP TABLE below.
      statement.execute(
          "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
              + "WHERE datname = current_database() AND pid <> pg_backend_pid() "
              + "AND backend_type = 'client backend' AND state LIKE 'idle in transaction%'");
      statement.execute(
          "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE NOT active");
      statement.execute("DROP TABLE IF EXISTS public.customers, public.traffic");
      statement.execute("CREATE TABLE public.customers (id BIGINT PRIMARY KEY, name TEXT NOT NULL)");
      statement.execute("ALTER TABLE public.customers REPLICA IDENTITY FULL");
      statement.execute(
          "INSERT INTO public.customers (id, name) "
              + "SELECT g, 'customer-' || g FROM generate_series(1, 20) g");
      statement.execute("CREATE TABLE public.traffic (id BIGSERIAL PRIMARY KEY, note TEXT NOT NULL)");
      statement.execute("ALTER TABLE public.traffic REPLICA IDENTITY FULL");
      PostgresLiveE2eSupport.transferPublicTableOwnership(statement, "customers", "traffic");
    }
    try (Connection runtime = PostgresLiveE2eSupport.openRuntimeConnection(source);
        Statement statement = runtime.createStatement();
        ResultSet setting = statement.executeQuery("SHOW synchronous_commit")) {
      setting.next();
      assertThat(setting.getString(1))
          .as("DBLog's role must commit locally so its own writes do not wait for the absent standby")
          .isEqualTo("local");
    }
  }

  // ---------------------------------------------------------------------------------------------
  // a. Restart during the hold

  /**
   * The held UPDATE is emitted from the log, the application is closed cleanly (its loop flushes
   * the checkpoint on shutdown), and a new application opens on the same state store path, source
   * id, slot and publication. Its TABLE dump must wait until the release: the restarted runtime
   * may never see the held commit in its stream again, so only its capture protects the read.
   */
  @Test
  void restartDuringTheHoldWaitsUntilTheHeldUpdateIsVisible() throws Exception {
    RelationalSourceConfig config = config("restart", List.of("public.customers"), Map.of());
    String slot = slotName(config);
    Path statePath = tempDir.resolve("restart-state");
    RecordingSink sink = new RecordingSink();
    Writer writer = null;
    try {
      try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(statePath);
          DbLogApplication<?> app = openApplication(config, stateStore, sink);
          Loop loop = Loop.start(app, "restart-first")) {
        runBaseline(app, stateStore, sink, loop);
        establishStandbySetting();
        writer = Writer.start("restart-writer", List.of(UPDATE_5));
        writer.awaitSyncRepWait(Duration.ofSeconds(10));
        String evidence = gapEvidence(writer.backendPid());
        awaitLogEvent(sink, loop, isUpdateOf5(), "the held UPDATE id=5", LOG_EVENT_TIMEOUT);
        log("restart: held UPDATE emitted before the restart" + evidence);
      }
      awaitSlotInactive(slot, Duration.ofSeconds(30));
      log("restart: slot after the clean close: " + slotPositions(slot));
      try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(statePath);
          DbLogApplication<?> app = openApplication(config, stateStore, sink);
          Loop loop = Loop.start(app, "restart-second")) {
        DumpRequest dump = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
        assertWaitsDuringHold(stateStore, dump, loop, "TABLE dump after the restart");
        releaseHoldAndAwait(writer);
        awaitCompleted(stateStore, dump, loop, AFTER_RELEASE_TIMEOUT);
        awaitConverged(sink, loop, CONVERGENCE_TIMEOUT);
      }
    } finally {
      releaseQuietly(writer);
    }
    assertNoStaleChunkRows(sink.events());
  }

  // ---------------------------------------------------------------------------------------------
  // b. Reconnect during the hold under continuous traffic

  /**
   * With log-connection-loss retry enabled and a background writer inserting into a second
   * captured table, DBLog's walsender is terminated after the held UPDATE was emitted. Once the
   * runtime has reconnected (a new walsender holds the slot), a TABLE dump of {@code customers} is
   * submitted; it must wait until the release while traffic keeps streaming, and then converge. The
   * traffic table must also arrive complete across the reconnect.
   */
  @Test
  void reconnectDuringTheHoldUnderTrafficWaitsUntilTheHeldUpdateIsVisible() throws Exception {
    RelationalSourceConfig config =
        config(
            "reconnect",
            List.of("public.customers", "public.traffic"),
            Map.of(
                "postgres.retryLogConnectionLoss", "true",
                "postgres.reconnectBackoff", "PT0.5S"));
    String slot = slotName(config);
    RecordingSink sink = new RecordingSink();
    Writer writer = null;
    Traffic traffic = null;
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("reconnect-state"));
        DbLogApplication<?> app = openApplication(config, stateStore, sink);
        Loop loop = Loop.start(app, "reconnect")) {
      try {
        runBaseline(app, stateStore, sink, loop);
        traffic = Traffic.start();
        awaitLogEvent(
            sink,
            loop,
            event -> event.tableId().equals(TRAFFIC_TABLE_ID) && event.captureOrigin() == CaptureOrigin.LOG,
            "traffic from the background writer",
            LOG_EVENT_TIMEOUT);

        establishStandbySetting();
        writer = Writer.start("reconnect-writer", List.of(UPDATE_5));
        writer.awaitSyncRepWait(Duration.ofSeconds(10));
        String evidence = gapEvidence(writer.backendPid());
        awaitLogEvent(sink, loop, isUpdateOf5(), "the held UPDATE id=5", LOG_EVENT_TIMEOUT);

        int walsender = slotActivePid(slot);
        assertThat(walsender).as("DBLog's walsender on slot %s", slot).isPositive();
        terminateBackend(walsender);
        int reconnected = awaitNewWalsender(slot, walsender, Duration.ofSeconds(60));
        log(
            "reconnect: terminated walsender "
                + walsender
                + ", reconnected as "
                + reconnected
                + evidence);

        long trafficBeforeDump = logEventCount(sink.events(), TRAFFIC_TABLE_ID);
        DumpRequest dump = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
        assertWaitsDuringHold(stateStore, dump, loop, "TABLE dump after the reconnect");
        long trafficAfterHold = logEventCount(sink.events(), TRAFFIC_TABLE_ID);
        log(
            "reconnect: traffic log events while the dump waited: "
                + (trafficAfterHold - trafficBeforeDump));
        assertThat(trafficAfterHold)
            .as("traffic log events keep streaming while the dump waits after the reconnect")
            .isGreaterThan(trafficBeforeDump);

        releaseHoldAndAwait(writer);
        awaitCompleted(stateStore, dump, loop, AFTER_RELEASE_TIMEOUT);
        traffic.stop();
        traffic.assertNoFailure();
        log("reconnect: background writer inserted " + traffic.inserted() + " rows");
        awaitConverged(sink, loop, CONVERGENCE_TIMEOUT);
        awaitTrafficComplete(sink, loop, CONVERGENCE_TIMEOUT);
      } finally {
        if (traffic != null) {
          traffic.stop();
        }
      }
    } finally {
      releaseQuietly(writer);
    }
    assertNoStaleChunkRows(sink.events());
  }

  // ---------------------------------------------------------------------------------------------
  // c. First start with history

  @Test
  void firstStartWithHistoryTableDumpWaitsForAHeldUpdate() throws Exception {
    runFirstStartWithHistory(HistoryChange.UPDATE_EXISTING, DumpScope.TABLE);
  }

  @Test
  void firstStartWithHistoryAllTablesDumpWaitsForAHeldUpdate() throws Exception {
    runFirstStartWithHistory(HistoryChange.UPDATE_EXISTING, DumpScope.ALL_TABLES);
  }

  @Test
  void firstStartWithHistoryTableDumpWaitsForAHeldInsertAboveTheMaximumKey() throws Exception {
    runFirstStartWithHistory(HistoryChange.INSERT_ABOVE_MAX, DumpScope.TABLE);
  }

  @Test
  void firstStartWithHistoryTableDumpWaitsForAHeldInsertIntoAnEmptyTable() throws Exception {
    runFirstStartWithHistory(HistoryChange.INSERT_INTO_EMPTY, DumpScope.TABLE);
  }

  @Test
  void firstStartWithHistoryAllTablesDumpWaitsForAHeldInsertIntoAnEmptyTable() throws Exception {
    runFirstStartWithHistory(HistoryChange.INSERT_INTO_EMPTY, DumpScope.ALL_TABLES);
  }

  /**
   * The slot is created before the hold, a commit is held, and the slot is advanced past it with
   * {@code pg_replication_slot_advance}, so DBLog's stream never carries it. DBLog then opens with
   * an empty state store on that slot and dumps. The dump must wait until the release (only the
   * capture knows the held transaction), and afterwards the held change must appear in the
   * emitted stream (as a chunk row) and the stream must replay to the source table.
   */
  private void runFirstStartWithHistory(HistoryChange change, DumpScope scope) throws Exception {
    if (change.emptyTable) {
      try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
          Statement statement = admin.createStatement()) {
        statement.execute("DELETE FROM public.customers");
      }
    }
    RelationalSourceConfig config = config("history", List.of("public.customers"), Map.of());
    String slot = slotName(config);
    createPublicationAndMetadataTables(config);
    createLogicalSlot(slot);
    RecordingSink sink = new RecordingSink();
    Writer writer = null;
    try {
      establishStandbySetting();
      writer = Writer.start("history-writer", List.of(change.sql));
      writer.awaitSyncRepWait(Duration.ofSeconds(10));
      String evidence = gapEvidence(writer.backendPid());
      String advancedTo = advanceSlotToFlushPosition(slot);
      log(
          "history "
              + change
              + "/"
              + scope
              + ": slot advanced to "
              + advancedTo
              + " ("
              + slotPositions(slot)
              + ")"
              + evidence);

      try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("history-state"));
          DbLogApplication<?> app = openApplication(config, stateStore, sink);
          Loop loop = Loop.start(app, "history")) {
        DumpRequest dump =
            scope == DumpScope.TABLE
                ? app.submit(DumpScope.TABLE, TABLE_ID, List.of())
                : app.submit(DumpScope.ALL_TABLES, null, List.of());
        assertWaitsDuringHold(stateStore, dump, loop, scope + " dump on a first start with history");
        assertThat(sink.events().stream().filter(change::carries).toList())
            .as("the held change must not reach the sink during the hold (the slot was advanced past it)")
            .isEmpty();

        releaseHoldAndAwait(writer);
        awaitCompleted(stateStore, dump, loop, AFTER_RELEASE_TIMEOUT);
        assertThat(sink.events())
            .as("the held change must be emitted as a chunk row after the release")
            .anyMatch(event -> change.carries(event) && event.captureOrigin() == CaptureOrigin.SELECT);
        awaitConverged(sink, loop, CONVERGENCE_TIMEOUT);
      }
    } finally {
      releaseQuietly(writer);
    }
    assertNoStaleChunkRows(sink.events());
  }

  // ---------------------------------------------------------------------------------------------
  // d. A long idle transaction that wrote the dumped table, open at the first dump read

  /**
   * A session updates a row of {@code public.customers} ({@code BEGIN; UPDATE ...}) and stays idle,
   * opened before DBLog's runtime makes its first dump read (DBLog opens afterwards on a slot and
   * publication prepared beforehand, because creating a logical slot waits for such a
   * transaction). It holds a write lock on the dumped table, so the capture tracks it: the dump must
   * not finish while that transaction is open; meanwhile a row inserted by another session must
   * still be streamed. After COMMIT the dump finishes (after the retry delay) and converges.
   */
  @Test
  void longIdleTransactionThatWroteTheDumpedTableDelaysTheFirstDumpButNotStreaming()
      throws Exception {
    RelationalSourceConfig config = config("idle", List.of("public.customers"), Map.of());
    String slot = slotName(config);
    createPublicationAndMetadataTables(config);
    createLogicalSlot(slot);
    RecordingSink sink = new RecordingSink();
    try (Connection idle = PostgresLiveE2eSupport.openAdminConnection(source)) {
      idle.setAutoCommit(false);
      String idleXid;
      try (Statement statement = idle.createStatement()) {
        statement.execute("UPDATE public.customers SET name = name WHERE id = 1");
        try (ResultSet xid = statement.executeQuery("SELECT pg_current_xact_id()::text")) {
          xid.next();
          idleXid = xid.getString(1);
        }
      }
      log("idle: transaction " + idleXid + " is open and idle");
      try {
        try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("idle-state"));
            DbLogApplication<?> app = openApplication(config, stateStore, sink);
            Loop loop = Loop.start(app, "idle")) {
          DumpRequest dump = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
          try (Connection other = PostgresLiveE2eSupport.openAdminConnection(source);
              Statement statement = other.createStatement()) {
            statement.execute(
                "INSERT INTO public.customers (id, name) VALUES (100, 'inserted-while-idle')");
          }
          awaitLogEvent(
              sink,
              loop,
              event ->
                  event.tableId().equals(TABLE_ID)
                      && event.captureOrigin() == CaptureOrigin.LOG
                      && event.operationType() == OperationType.INSERT
                      && "100".equals(keyOf(event)),
              "the INSERT id=100 from another session",
              Duration.ofSeconds(40));
          assertWaitsDuringHold(
              stateStore, dump, loop, "TABLE dump while transaction " + idleXid + " is open");

          idle.commit();
          long committedAt = System.nanoTime();
          awaitCompleted(stateStore, dump, loop, Duration.ofSeconds(60));
          log(
              "idle: dump finished "
                  + Duration.ofNanos(System.nanoTime() - committedAt).toMillis()
                  + " ms after the idle transaction committed");
          awaitConverged(sink, loop, CONVERGENCE_TIMEOUT);
        }
      } finally {
        try {
          idle.rollback();
        } catch (SQLException ignored) {
          // already committed or the connection is gone
        }
      }
    }
    assertNoStaleChunkRows(sink.events());
  }

  /**
   * Two sessions stay idle in transactions opened before the first dump read: one only took a
   * transaction id, the other wrote {@code public.traffic}, which this runtime does not capture.
   * Neither holds a write lock on a captured table, so the capture does not track them and the
   * TABLE dump of {@code public.customers} finishes while both are open.
   */
  @Test
  void idleTransactionsThatWroteNoCapturedTableDoNotDelayTheFirstDump() throws Exception {
    RelationalSourceConfig config = config("idlefree", List.of("public.customers"), Map.of());
    String slot = slotName(config);
    createPublicationAndMetadataTables(config);
    createLogicalSlot(slot);
    RecordingSink sink = new RecordingSink();
    try (Connection idOnly = PostgresLiveE2eSupport.openAdminConnection(source);
        Connection otherTable = PostgresLiveE2eSupport.openAdminConnection(source)) {
      idOnly.setAutoCommit(false);
      otherTable.setAutoCommit(false);
      try (Statement statement = idOnly.createStatement();
          ResultSet xid = statement.executeQuery("SELECT pg_current_xact_id()::text")) {
        xid.next();
        log("idlefree: transaction " + xid.getString(1) + " holds only an id and stays idle");
      }
      try (Statement statement = otherTable.createStatement()) {
        statement.execute("INSERT INTO public.traffic (note) VALUES ('idle-uncaptured')");
      }
      log("idlefree: another transaction wrote public.traffic (not captured) and stays idle");
      try {
        try (H2RuntimeStateStore stateStore =
                new H2RuntimeStateStore(tempDir.resolve("idlefree-state"));
            DbLogApplication<?> app = openApplication(config, stateStore, sink);
            Loop loop = Loop.start(app, "idlefree")) {
          DumpRequest dump = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
          awaitCompleted(stateStore, dump, loop, BASELINE_TIMEOUT);
          log("idlefree: dump finished while both transactions were open");
          awaitConverged(sink, loop, CONVERGENCE_TIMEOUT);
        }
      } finally {
        idOnly.rollback();
        otherTable.rollback();
      }
    }
    assertNoStaleChunkRows(sink.events());
  }

  // ---------------------------------------------------------------------------------------------
  // f. A held commit on another captured table

  /**
   * The runtime captures both tables. A writer's INSERT into {@code public.traffic} is held in
   * SyncRep after its commit record was flushed, so logical decoding emits it while it is still
   * invisible. A TABLE dump of {@code public.customers} does not wait for it and finishes during
   * the hold; a TABLE dump of {@code public.traffic} waits until the release.
   */
  @Test
  void aHeldCommitOnAnotherTableDoesNotDelayADumpButDelaysADumpOfItsTable() throws Exception {
    RelationalSourceConfig config =
        config("pertable", List.of("public.customers", "public.traffic"), Map.of());
    RecordingSink sink = new RecordingSink();
    Writer writer = null;
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("pertable-state"));
        DbLogApplication<?> app = openApplication(config, stateStore, sink);
        Loop loop = Loop.start(app, "pertable")) {
      runBaseline(app, stateStore, sink, loop);
      establishStandbySetting();
      writer =
          Writer.start("pertable-writer", List.of("INSERT INTO public.traffic (note) VALUES ('held')"));
      writer.awaitSyncRepWait(Duration.ofSeconds(10));
      awaitLogEvent(
          sink,
          loop,
          event ->
              event.tableId().equals(TRAFFIC_TABLE_ID)
                  && event.captureOrigin() == CaptureOrigin.LOG
                  && event.operationType() == OperationType.INSERT,
          "the held INSERT into public.traffic",
          LOG_EVENT_TIMEOUT);
      log("pertable: INSERT into public.traffic emitted and held in SyncRep");

      DumpRequest customersDump = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
      awaitCompleted(stateStore, customersDump, loop, BASELINE_TIMEOUT);
      String evidence = gapEvidence(writer.backendPid());
      assertThat(evidence).as("the writer is still held").contains("wait_event=SyncRep");
      log("pertable: TABLE dump of public.customers finished during the hold" + evidence);

      DumpRequest trafficDump = app.submit(DumpScope.TABLE, TRAFFIC_TABLE_ID, List.of());
      assertWaitsDuringHold(
          stateStore, trafficDump, loop, "TABLE dump of public.traffic during the held commit on it");
      releaseHoldAndAwait(writer);
      awaitCompleted(stateStore, trafficDump, loop, AFTER_RELEASE_TIMEOUT);
      awaitConverged(sink, loop, CONVERGENCE_TIMEOUT);
      awaitTrafficComplete(sink, loop, CONVERGENCE_TIMEOUT);
    } finally {
      releaseQuietly(writer);
    }
    assertNoStaleChunkRows(sink.events());
  }

  // ---------------------------------------------------------------------------------------------
  // e. A prepared transaction whose COMMIT PREPARED is held

  /**
   * {@code BEGIN; UPDATE ...; PREPARE TRANSACTION} runs before the hold; with the absent standby
   * set, {@code COMMIT PREPARED} from a writer thread waits on SyncRep. Logical decoding emits the
   * UPDATE at the flushed COMMIT PREPARED record; the TABLE dump submitted afterwards must wait
   * until the release and converge.
   */
  @Test
  void heldCommitPreparedMakesTheDumpWaitUntilItIsVisible() throws Exception {
    RelationalSourceConfig config = config("prepared", List.of("public.customers"), Map.of());
    RecordingSink sink = new RecordingSink();
    Writer writer = null;
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("prepared-state"));
        DbLogApplication<?> app = openApplication(config, stateStore, sink);
        Loop loop = Loop.start(app, "prepared")) {
      runBaseline(app, stateStore, sink, loop);
      try (Connection preparer = PostgresLiveE2eSupport.openAdminConnection(source);
          Statement statement = preparer.createStatement()) {
        statement.execute("BEGIN");
        statement.execute(UPDATE_5);
        statement.execute("PREPARE TRANSACTION '" + PREPARED_GID + "'");
      }
      String preparedXid = preparedTransactionXid();
      assertThat(preparedXid).as("prepared transaction %s", PREPARED_GID).isNotNull();

      establishStandbySetting();
      writer = Writer.start("prepared-writer", List.of("COMMIT PREPARED '" + PREPARED_GID + "'"));
      writer.awaitSyncRepWait(Duration.ofSeconds(10));
      String evidence = gapEvidence(writer.backendPid());
      awaitLogEvent(sink, loop, isUpdateOf5(), "the UPDATE id=5 of the prepared transaction", LOG_EVENT_TIMEOUT);
      log("prepared: transaction " + preparedXid + " held in COMMIT PREPARED" + evidence);

      DumpRequest dump = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
      assertWaitsDuringHold(stateStore, dump, loop, "TABLE dump during a held COMMIT PREPARED");
      releaseHoldAndAwait(writer);
      awaitCompleted(stateStore, dump, loop, AFTER_RELEASE_TIMEOUT);
      awaitConverged(sink, loop, CONVERGENCE_TIMEOUT);
    } finally {
      releaseQuietly(writer);
      try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
          Statement statement = admin.createStatement()) {
        rollbackPreparedTransactions(statement);
      } catch (SQLException failure) {
        System.out.println("[visibility-forced] could not roll back prepared transactions: " + failure);
      }
    }
    assertNoStaleChunkRows(sink.events());
  }

  // ---------------------------------------------------------------------------------------------
  // Steps shared by the cases

  private RelationalSourceConfig config(
      String prefix, List<String> capturedTables, Map<String, String> extraOptions) {
    return config(
        prefix + "Source" + caseNumber,
        capturedTables,
        prefix + "_pub_" + caseNumber,
        prefix + "_slot_" + caseNumber,
        extraOptions);
  }

  private static RelationalSourceConfig config(
      String sourceId,
      List<String> capturedTables,
      String publication,
      String slot,
      Map<String, String> extraOptions) {
    Map<String, String> options = new HashMap<>(extraOptions);
    options.put("postgres.publicationName", publication);
    options.put("postgres.slotName", slot);
    return new RelationalSourceConfig(
        sourceId,
        source.getJdbcUrl(),
        PostgresLiveE2eSupport.RUNTIME_USERNAME,
        PostgresLiveE2eSupport.RUNTIME_PASSWORD,
        source.getDatabaseName(),
        capturedTables,
        options,
        false);
  }

  private static String slotName(RelationalSourceConfig config) {
    return config.options().get("postgres.slotName");
  }

  private static DbLogApplication<?> openApplication(
      RelationalSourceConfig config, H2RuntimeStateStore stateStore, ChangeEventSink sink)
      throws Exception {
    return DbLogApplication.open(
        new PostgresSourceAdapter(),
        config,
        stateStore,
        null,
        sink,
        100,
        null,
        ControlPlaneEventCaptureOptions.disabled());
  }

  /** TABLE dump of all rows before the hold, so the emitted stream can be replayed. */
  private static void runBaseline(
      DbLogApplication<?> app, H2RuntimeStateStore stateStore, RecordingSink sink, Loop loop)
      throws Exception {
    DumpRequest baseline = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
    awaitCompleted(stateStore, baseline, loop, BASELINE_TIMEOUT);
    awaitConverged(sink, loop, CONVERGENCE_TIMEOUT);
  }

  /**
   * Opens and closes a DBLog application with the case's publication and a throwaway slot, so the
   * publication and DBLog's metadata tables exist before the case creates its own slot (a slot
   * whose start precedes the publication cannot decode it). The throwaway slot is dropped.
   */
  private void createPublicationAndMetadataTables(RelationalSourceConfig config) throws Exception {
    String warmSlot = slotName(config) + "_warm";
    RelationalSourceConfig warm =
        config(
            config.sourceId() + "Warm",
            config.capturedTables(),
            config.options().get("postgres.publicationName"),
            warmSlot,
            Map.of());
    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("warm-state-" + caseNumber));
        DbLogApplication<?> ignored = openApplication(warm, stateStore, new RecordingSink())) {
      // Opening creates the publication, the metadata tables and the throwaway slot.
    }
    awaitSlotInactive(warmSlot, Duration.ofSeconds(30));
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        PreparedStatement drop = admin.prepareStatement("SELECT pg_drop_replication_slot(?)")) {
      drop.setString(1, warmSlot);
      drop.executeQuery().close();
    }
  }

  private static void createLogicalSlot(String slot) throws SQLException {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        PreparedStatement create =
            admin.prepareStatement("SELECT pg_create_logical_replication_slot(?, 'pgoutput')")) {
      create.setString(1, slot);
      create.executeQuery().close();
    }
  }

  /** Advances the slot to the current WAL flush position, past the held commit record. */
  private static String advanceSlotToFlushPosition(String slot) throws SQLException {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        PreparedStatement advance =
            admin.prepareStatement(
                "SELECT end_lsn::text FROM pg_replication_slot_advance(?, pg_current_wal_flush_lsn())")) {
      advance.setString(1, slot);
      try (ResultSet resultSet = advance.executeQuery()) {
        resultSet.next();
        return resultSet.getString(1);
      }
    }
  }

  private static String slotPositions(String slot) throws SQLException {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        PreparedStatement query =
            admin.prepareStatement(
                "SELECT restart_lsn::text, confirmed_flush_lsn::text, active, "
                    + "pg_current_wal_flush_lsn()::text FROM pg_replication_slots WHERE slot_name = ?")) {
      query.setString(1, slot);
      try (ResultSet resultSet = query.executeQuery()) {
        if (!resultSet.next()) {
          return "slot " + slot + " missing";
        }
        return String.format(
            "slot %s restart_lsn=%s confirmed_flush_lsn=%s active=%s wal_flush=%s",
            slot,
            resultSet.getString(1),
            resultSet.getString(2),
            resultSet.getBoolean(3),
            resultSet.getString(4));
      }
    }
  }

  /** The slot's walsender pid, or 0 when no process holds the slot. */
  private static int slotActivePid(String slot) throws SQLException {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        PreparedStatement query =
            admin.prepareStatement(
                "SELECT active_pid FROM pg_replication_slots WHERE slot_name = ?")) {
      query.setString(1, slot);
      try (ResultSet resultSet = query.executeQuery()) {
        if (!resultSet.next()) {
          throw new AssertionError("slot " + slot + " does not exist");
        }
        int pid = resultSet.getInt(1);
        return resultSet.wasNull() ? 0 : pid;
      }
    }
  }

  private static void awaitSlotInactive(String slot, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (slotActivePid(slot) != 0) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("slot " + slot + " still active after " + timeout);
      }
      Thread.sleep(50L);
    }
  }

  private static int awaitNewWalsender(String slot, int oldPid, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (true) {
      int pid = slotActivePid(slot);
      if (pid != 0 && pid != oldPid) {
        return pid;
      }
      if (System.nanoTime() > deadline) {
        throw new AssertionError(
            "DBLog did not reconnect to slot " + slot + " within " + timeout + " (active_pid=" + pid + ")");
      }
      Thread.sleep(50L);
    }
  }

  private static void terminateBackend(int pid) throws SQLException {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement();
        ResultSet terminated = statement.executeQuery("SELECT pg_terminate_backend(" + pid + ")")) {
      terminated.next();
      assertThat(terminated.getBoolean(1)).as("pg_terminate_backend(%s)", pid).isTrue();
    }
  }

  private static String preparedTransactionXid() throws SQLException {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement();
        ResultSet prepared =
            statement.executeQuery(
                "SELECT transaction::text FROM pg_prepared_xacts WHERE gid = '" + PREPARED_GID + "'")) {
      return prepared.next() ? prepared.getString(1) : null;
    }
  }

  private static void rollbackPreparedTransactions(Statement statement) throws SQLException {
    List<String> gids = new ArrayList<>();
    try (ResultSet prepared =
        statement.executeQuery(
            "SELECT gid FROM pg_prepared_xacts WHERE database = current_database()")) {
      while (prepared.next()) {
        gids.add(prepared.getString(1));
      }
    }
    for (String gid : gids) {
      statement.execute("ROLLBACK PREPARED '" + gid.replace("'", "''") + "'");
    }
  }

  private static void establishStandbySetting() throws Exception {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      statement.execute("ALTER SYSTEM SET synchronous_standby_names = '" + ABSENT_STANDBY + "'");
      statement.execute("SELECT pg_reload_conf()");
    }
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
          Statement statement = admin.createStatement();
          ResultSet setting = statement.executeQuery("SHOW synchronous_standby_names")) {
        setting.next();
        if (ABSENT_STANDBY.equals(setting.getString(1))) {
          return;
        }
      }
      Thread.sleep(50L);
    }
    throw new AssertionError("synchronous_standby_names did not take effect");
  }

  private static void releaseHold(Statement statement) throws SQLException {
    statement.execute("ALTER SYSTEM RESET synchronous_standby_names");
    statement.execute("SELECT pg_reload_conf()");
  }

  private static void releaseHoldAndAwait(Writer writer) throws Exception {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      releaseHold(statement);
    }
    writer.awaitCompletion(Duration.ofSeconds(30));
  }

  /** Releases the hold and waits for the writer without masking an earlier failure. */
  private static void releaseQuietly(Writer writer) {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      releaseHold(statement);
    } catch (SQLException failure) {
      System.out.println("[visibility-forced] could not release the hold: " + failure);
    }
    if (writer != null) {
      writer.joinQuietly(Duration.ofSeconds(30));
    }
  }

  /** Evidence that the held writer is in progress for new snapshots: its xid and a snapshot. */
  private static String gapEvidence(int writerPid) throws SQLException {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT a.backend_xid, a.wait_event, pg_current_snapshot(), "
                    + "(SELECT name FROM public.customers WHERE id = 5) "
                    + "FROM pg_stat_activity a WHERE a.pid = " + writerPid)) {
      if (!resultSet.next()) {
        return "; writer pid " + writerPid + " not found";
      }
      return String.format(
          "; writer xid=%s wait_event=%s snapshot=%s visible id=5 name=%s",
          resultSet.getString(1), resultSet.getString(2), resultSet.getString(3), resultSet.getString(4));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Waiting and checking

  private static void assertWaitsDuringHold(
      H2RuntimeStateStore stateStore, DumpRequest request, Loop loop, String label)
      throws Exception {
    long deadline = System.nanoTime() + HOLD_OBSERVATION.toNanos();
    while (System.nanoTime() < deadline) {
      loop.check();
      DumpRequestState state = state(stateStore, request);
      if (state == DumpRequestState.COMPLETED || state == DumpRequestState.FAILED) {
        throw new AssertionError(label + " reached " + state + " while the hold lasted");
      }
      Thread.sleep(50L);
    }
    log(label + ": still " + state(stateStore, request) + " after " + HOLD_OBSERVATION + " of hold");
  }

  private static void awaitCompleted(
      H2RuntimeStateStore stateStore, DumpRequest request, Loop loop, Duration timeout)
      throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (true) {
      loop.check();
      DumpRequestState state = state(stateStore, request);
      if (state == DumpRequestState.COMPLETED) {
        return;
      }
      if (state == DumpRequestState.FAILED) {
        throw new AssertionError(
            "request " + request.requestId() + " failed: "
                + stateStore.dumpRequests().loadStatus(request.requestId()).orElseThrow());
      }
      if (System.nanoTime() > deadline) {
        throw new AssertionError(
            "request " + request.requestId() + " not completed within " + timeout + "; state=" + state);
      }
      Thread.sleep(50L);
    }
  }

  private static DumpRequestState state(H2RuntimeStateStore stateStore, DumpRequest request) {
    return stateStore
        .dumpRequests()
        .loadStatus(request.requestId())
        .map(status -> status.state())
        .orElse(null);
  }

  private static void awaitLogEvent(
      RecordingSink sink, Loop loop, Predicate<ChangeEvent> match, String description, Duration timeout)
      throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (sink.events().stream().noneMatch(match)) {
      loop.check();
      if (System.nanoTime() > deadline) {
        throw new AssertionError("DBLog did not emit " + description + " within " + timeout);
      }
      Thread.sleep(20L);
    }
  }

  private static Predicate<ChangeEvent> isUpdateOf5() {
    return event ->
        event.tableId().equals(TABLE_ID)
            && event.captureOrigin() == CaptureOrigin.LOG
            && event.operationType() == OperationType.UPDATE
            && "5".equals(keyOf(event))
            && "customer-5-v2".equals(nameOf(event));
  }

  /** Waits until the replayed stream for {@code public.customers} equals the source table. */
  private static void awaitConverged(RecordingSink sink, Loop loop, Duration timeout)
      throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      loop.check();
      if (replay(sink.events()).equals(sourceRows())) {
        return;
      }
      Thread.sleep(50L);
    }
    assertThat(replay(sink.events()))
        .as("emitted stream for public.customers replayed in sink order, compared with the source")
        .isEqualTo(sourceRows());
  }

  /** Waits until every source row of {@code public.traffic} was emitted from the log. */
  private static void awaitTrafficComplete(RecordingSink sink, Loop loop, Duration timeout)
      throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (true) {
      loop.check();
      Set<String> missing = trafficSourceIds();
      missing.removeAll(emittedTrafficIds(sink.events()));
      if (missing.isEmpty()) {
        return;
      }
      if (System.nanoTime() > deadline) {
        throw new AssertionError(
            missing.size() + " traffic rows never emitted, for example " + missing.stream().limit(10).toList());
      }
      Thread.sleep(50L);
    }
  }

  private static void assertNoStaleChunkRows(List<ChangeEvent> events) {
    assertThat(staleChunkRows(events))
        .as("chunk rows emitted after a log event for their key that carry a different value")
        .isEmpty();
  }

  /**
   * Chunk rows of {@code public.customers} emitted after a log event for the same key whose value
   * they contradict: any chunk row after a log DELETE, or with a name other than the last log
   * event's. Valid because each case changes every key at most once while DBLog runs.
   */
  private static List<String> staleChunkRows(List<ChangeEvent> events) {
    Map<String, ChangeEvent> lastLogEvent = new HashMap<>();
    List<String> stale = new ArrayList<>();
    for (ChangeEvent event : events) {
      if (!event.tableId().equals(TABLE_ID)) {
        continue;
      }
      String id = keyOf(event);
      if (event.captureOrigin() == CaptureOrigin.LOG) {
        lastLogEvent.put(id, event);
        continue;
      }
      ChangeEvent log = lastLogEvent.get(id);
      if (event.captureOrigin() != CaptureOrigin.SELECT || log == null) {
        continue;
      }
      if (log.operationType() == OperationType.DELETE
          || !Objects.equals(nameOf(event), nameOf(log))) {
        stale.add(
            "SELECT row id=" + id + " name=" + nameOf(event) + " at "
                + event.sourcePosition().displayValue() + " after LOG " + log.operationType()
                + " name=" + nameOf(log) + " at " + log.sourcePosition().displayValue());
      }
    }
    return stale;
  }

  private static Map<String, String> replay(List<ChangeEvent> events) {
    Map<String, String> state = new TreeMap<>();
    for (ChangeEvent event : events) {
      if (!event.tableId().equals(TABLE_ID)) {
        continue;
      }
      switch (event.operationType()) {
        case DELETE -> state.remove(keyOf(event));
        case INSERT, UPDATE -> state.put(keyOf(event), nameOf(event));
        default -> {}
      }
    }
    return state;
  }

  private static Map<String, String> sourceRows() throws SQLException {
    Map<String, String> rows = new TreeMap<>();
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement();
        ResultSet resultSet = statement.executeQuery("SELECT id, name FROM public.customers")) {
      while (resultSet.next()) {
        rows.put(resultSet.getString(1), resultSet.getString(2));
      }
    }
    return rows;
  }

  private static Set<String> trafficSourceIds() throws SQLException {
    Set<String> ids = new TreeSet<>();
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement();
        ResultSet resultSet = statement.executeQuery("SELECT id FROM public.traffic")) {
      while (resultSet.next()) {
        ids.add(resultSet.getString(1));
      }
    }
    return ids;
  }

  private static Set<String> emittedTrafficIds(List<ChangeEvent> events) {
    Set<String> ids = new TreeSet<>();
    for (ChangeEvent event : events) {
      if (event.tableId().equals(TRAFFIC_TABLE_ID)
          && event.captureOrigin() == CaptureOrigin.LOG
          && event.operationType() == OperationType.INSERT) {
        ids.add(keyOf(event));
      }
    }
    return ids;
  }

  private static long logEventCount(List<ChangeEvent> events, TableId tableId) {
    return events.stream()
        .filter(event -> event.tableId().equals(tableId) && event.captureOrigin() == CaptureOrigin.LOG)
        .count();
  }

  private static String keyOf(ChangeEvent event) {
    return String.valueOf(event.primaryKey().get("id"));
  }

  private static String nameOf(ChangeEvent event) {
    return event.afterRow() == null ? null : String.valueOf(event.afterRow().get("name"));
  }

  private static void log(String message) {
    System.out.println("[visibility-forced] case " + caseNumber + " " + message);
  }

  private static int freeLoopbackPort() throws Exception {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }

  private enum HistoryChange {
    UPDATE_EXISTING(UPDATE_5, "5", "customer-5-v2", false),
    INSERT_ABOVE_MAX(
        "INSERT INTO public.customers (id, name) VALUES (21, 'customer-21-held')",
        "21",
        "customer-21-held",
        false),
    INSERT_INTO_EMPTY(
        "INSERT INTO public.customers (id, name) VALUES (1, 'customer-1-held')",
        "1",
        "customer-1-held",
        true);

    private final String sql;
    private final String key;
    private final String name;
    private final boolean emptyTable;

    HistoryChange(String sql, String key, String name, boolean emptyTable) {
      this.sql = sql;
      this.key = key;
      this.name = name;
      this.emptyTable = emptyTable;
    }

    /** Whether the event carries the held change's new value for its key. */
    boolean carries(ChangeEvent event) {
      return event.tableId().equals(TABLE_ID)
          && event.operationType() != OperationType.DELETE
          && key.equals(keyOf(event))
          && name.equals(nameOf(event));
    }
  }

  /**
   * DBLog's production loop ({@code RuntimeRequestPump.runUntilStopped}) on its own thread, as the
   * runtime host runs it. Requests are submitted from the test thread.
   */
  private static final class Loop implements AutoCloseable {
    private final RuntimeRequestPump<?> pump;
    private final Thread thread;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    private Loop(RuntimeRequestPump<?> pump, ThrowingRunnable body, String name) {
      this.pump = pump;
      this.thread =
          new Thread(
              () -> {
                try {
                  body.run();
                } catch (Throwable ex) {
                  failure.set(ex);
                }
              },
              "visibility-forced-loop-" + name);
      this.thread.start();
    }

    static <TX extends SourceTransaction<?>> Loop start(DbLogApplication<TX> app, String name) {
      RelationalRuntimeStack<TX> stack = app.stack();
      return new Loop(
          stack.requestPump(),
          () -> stack.requestPump().runUntilStopped(stack.coordinator(), name + "-streaming"),
          name);
    }

    void check() {
      if (failure.get() != null) {
        throw new AssertionError("DBLog loop failed", failure.get());
      }
      if (!thread.isAlive()) {
        throw new AssertionError("DBLog loop stopped");
      }
    }

    @Override
    public void close() throws InterruptedException {
      pump.requestStop();
      thread.join(Duration.ofSeconds(60).toMillis());
      if (thread.isAlive()) {
        throw new AssertionError("DBLog loop did not stop within 60 s");
      }
      if (failure.get() != null) {
        System.out.println("[visibility-forced] DBLog loop ended with " + failure.get());
      }
    }
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  /** One writer on its own administrator connection, outside DBLog, waiting for the standby. */
  private static final class Writer {
    private final Thread thread;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile int backendPid;
    private volatile boolean done;

    private Writer(String name, List<String> statements) {
      this.thread =
          new Thread(
              () -> {
                try (Connection connection = PostgresLiveE2eSupport.openAdminConnection(source);
                    Statement statement = connection.createStatement()) {
                  statement.execute("SET synchronous_commit = on");
                  try (ResultSet pid = statement.executeQuery("SELECT pg_backend_pid()")) {
                    pid.next();
                    backendPid = pid.getInt(1);
                  }
                  for (String sql : statements) {
                    statement.execute(sql);
                  }
                } catch (Throwable ex) {
                  failure.set(ex);
                } finally {
                  done = true;
                }
              },
              "visibility-forced-" + name);
    }

    static Writer start(String name, List<String> statements) {
      Writer writer = new Writer(name, statements);
      writer.thread.start();
      return writer;
    }

    int backendPid() {
      return backendPid;
    }

    void awaitSyncRepWait(Duration timeout) throws Exception {
      long deadline = System.nanoTime() + timeout.toNanos();
      while (System.nanoTime() < deadline) {
        if (done) {
          throw new AssertionError(
              "writer finished before the hold was established; failure=" + failure.get());
        }
        if (backendPid != 0) {
          try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
              Statement statement = admin.createStatement();
              ResultSet wait =
                  statement.executeQuery(
                      "SELECT wait_event FROM pg_stat_activity WHERE pid = " + backendPid)) {
            if (wait.next() && "SyncRep".equals(wait.getString(1))) {
              return;
            }
          }
        }
        Thread.sleep(20L);
      }
      throw new AssertionError("writer did not reach the SyncRep wait within " + timeout);
    }

    void awaitCompletion(Duration timeout) throws Exception {
      thread.join(timeout.toMillis());
      if (thread.isAlive()) {
        throw new AssertionError("writer still blocked after " + timeout);
      }
      if (failure.get() != null) {
        throw new AssertionError("writer failed", failure.get());
      }
    }

    void joinQuietly(Duration timeout) {
      try {
        thread.join(timeout.toMillis());
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Continuous inserts into {@code public.traffic}, committed locally so they never wait. */
  private static final class Traffic {
    private final Thread thread;
    private final AtomicBoolean stop = new AtomicBoolean();
    private final AtomicLong inserted = new AtomicLong();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    private Traffic() {
      this.thread =
          new Thread(
              () -> {
                try (Connection connection = PostgresLiveE2eSupport.openAdminConnection(source);
                    Statement statement = connection.createStatement()) {
                  statement.execute("SET synchronous_commit = local");
                  while (!stop.get()) {
                    statement.execute("INSERT INTO public.traffic (note) VALUES ('traffic')");
                    inserted.incrementAndGet();
                    Thread.sleep(10L);
                  }
                } catch (Throwable ex) {
                  failure.set(ex);
                }
              },
              "visibility-forced-traffic");
    }

    static Traffic start() {
      Traffic traffic = new Traffic();
      traffic.thread.start();
      return traffic;
    }

    void stop() throws InterruptedException {
      stop.set(true);
      thread.join(Duration.ofSeconds(30).toMillis());
    }

    long inserted() {
      return inserted.get();
    }

    void assertNoFailure() {
      if (failure.get() != null) {
        throw new AssertionError("background writer failed", failure.get());
      }
    }
  }

  /** Records every emitted event in sink order. */
  private static final class RecordingSink implements ChangeEventSink {
    private final List<ChangeEvent> events = new ArrayList<>();

    @Override
    public synchronized void appendEvents(List<ChangeEvent> batch) {
      events.addAll(batch);
    }

    synchronized List<ChangeEvent> events() {
      return List.copyOf(events);
    }
  }
}
