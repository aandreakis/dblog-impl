package io.github.aandreakis.dblog.e2e;

import static io.github.aandreakis.dblog.testsupport.DockerAvailabilityGate.assumeDockerIsAvailable;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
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
import io.github.aandreakis.dblog.sink.api.ChangeEventSink;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.testsupport.LivePostgresTestContainers;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Forced reproduction of the PostgreSQL commit-visibility gap.
 *
 * <p>On a PostgreSQL primary, a committing transaction flushes its commit record, marks clog, waits
 * for synchronous replication if required, and only then leaves the ProcArray. Logical decoding
 * sends the transaction once the commit record is flushed; new snapshots see it only after it
 * leaves the ProcArray. These tests hold one writer in that gap by naming a synchronous standby that
 * does not exist, while the DBLog role runs with {@code synchronous_commit = local} so that its own
 * watermark and heartbeat writes do not wait. A chunk read taken during the hold misses the
 * writer's change although DBLog has already received it from the log.
 *
 * <p>Each forced case asserts the correct outcome: no chunk row may carry the value from before a
 * change that DBLog emitted earlier, and after the hold is released the emitted stream must replay
 * to the source table. The control cases run the same steps without a gap and must pass.
 *
 * <p>Each case also asserts whether the request finished while the hold lasted. When DBLog has
 * already processed the held change from the log before the window (the streamed update, the
 * delete, the repair), the fix must not read the chunk until the change is visible, so the request
 * must not finish during the hold. When the held change is still unread at the window, DBLog reads
 * it inside the window and the chunk row loses to it, so the request must finish during the hold;
 * the control cases must finish too. All cases must converge after the release.
 *
 * <p>The class owns its PostgreSQL container, bound to 127.0.0.1, so the server and role settings
 * changed here never reach the shared e2e containers.
 */
@Tag("integration-docker")
class LiveModePostgresCommitVisibilityGapTests {
  private static final TableId TABLE_ID = new TableId("appdb", "public", "customers");
  private static final String ABSENT_STANDBY = "dblog_absent_standby";
  private static final Duration HOLD_OBSERVATION = Duration.ofSeconds(3);

  private static PostgreSQLContainer source;
  private static int caseCounter;

  @TempDir Path tempDir;

  private int caseNumber;

  @BeforeAll
  static void startSource() throws Exception {
    assumeDockerIsAvailable();
    source = LivePostgresTestContainers.newDefaultContainer();
    source.setPortBindings(List.of("127.0.0.1:" + freeLoopbackPort() + ":5432"));
    source.start();
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      PostgresLiveE2eSupport.createRuntimeRole(source, statement);
      statement.execute(
          "ALTER ROLE " + PostgresLiveE2eSupport.RUNTIME_USERNAME + " SET synchronous_commit = local");
      try (ResultSet version = statement.executeQuery("SELECT version()")) {
        version.next();
        System.out.println("[visibility-gap] source server: " + version.getString(1));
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
      statement.execute(
          "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE NOT active");
      statement.execute("DROP TABLE IF EXISTS public.customers");
      statement.execute("CREATE TABLE public.customers (id BIGINT PRIMARY KEY, name TEXT NOT NULL)");
      statement.execute("ALTER TABLE public.customers REPLICA IDENTITY FULL");
      for (int id = 1; id <= 20; id++) {
        statement.execute(
            "INSERT INTO public.customers (id, name) VALUES (" + id + ", 'customer-" + id + "')");
      }
      PostgresLiveE2eSupport.transferPublicTableOwnership(statement, "customers");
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

  @Test
  void tableDumpDoesNotWriteBackAnUpdateStreamedBeforeItBecameVisible() throws Exception {
    runCase(Change.UPDATE, Request.TABLE, Hold.ABSENT_STANDBY, ReadState.STREAMED_BEFORE_WINDOW);
  }

  @Test
  void tableDumpDoesNotWriteBackAnUpdateStillUnreadWhenTheWindowOpens() throws Exception {
    runCase(Change.UPDATE, Request.TABLE, Hold.ABSENT_STANDBY, ReadState.UNREAD_AT_WINDOW);
  }

  @Test
  void targetedRepairDoesNotWriteBackAnUpdateStreamedBeforeItBecameVisible() throws Exception {
    runCase(Change.UPDATE, Request.PRIMARY_KEY, Hold.ABSENT_STANDBY, ReadState.STREAMED_BEFORE_WINDOW);
  }

  @Test
  void tableDumpDoesNotResurrectARowDeletedBeforeTheDeleteBecameVisible() throws Exception {
    runCase(Change.DELETE, Request.TABLE, Hold.ABSENT_STANDBY, ReadState.STREAMED_BEFORE_WINDOW);
  }

  @Test
  void controlWithoutAnyHoldConverges() throws Exception {
    runCase(Change.UPDATE, Request.TABLE, Hold.NONE, ReadState.STREAMED_BEFORE_WINDOW);
  }

  @Test
  void controlWithTheStandbySettingButALocalWriterConverges() throws Exception {
    runCase(Change.UPDATE, Request.TABLE, Hold.SETTING_ONLY, ReadState.STREAMED_BEFORE_WINDOW);
  }

  private void runCase(Change change, Request request, Hold hold, ReadState readState)
      throws Exception {
    RelationalSourceConfig config =
        PostgresLiveE2eSupport.sourceConfig(
            source,
            "gapSource" + caseNumber,
            List.of("public.customers"),
            "gap_pub_" + caseNumber,
            "gap_slot_" + caseNumber);
    RecordingSink sink = new RecordingSink();
    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("visibility-gap-state"));
        DbLogApplication<?> app =
            DbLogApplication.open(
                new PostgresSourceAdapter(),
                config,
                stateStore,
                null,
                sink,
                100,
                null,
                ControlPlaneEventCaptureOptions.disabled())) {
      // Baseline copy of all rows, so the emitted stream can be replayed against the source.
      DumpRequest baseline = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
      app.processPendingRequests(Duration.ofMillis(20));
      LiveModePostgresAllTablesConvergenceTests.drainUntilIdle(app);
      assertThat(state(stateStore, baseline)).isEqualTo(DumpRequestState.COMPLETED);
      assertThat(replay(sink.events())).isEqualTo(sourceRows());

      Writer writer = null;
      Thread worker = null;
      AtomicReference<Throwable> workerFailure = new AtomicReference<>();
      List<ChangeEvent> eventsDuringHold;
      DumpRequest dump;
      boolean finishedDuringHold;
      String gapEvidence = "";
      try {
        if (hold != Hold.NONE) {
          establishStandbySetting();
        }
        writer = Writer.start(change, hold == Hold.ABSENT_STANDBY);
        if (hold == Hold.ABSENT_STANDBY) {
          writer.awaitSyncRepWait(Duration.ofSeconds(10));
          gapEvidence = gapEvidence(writer.backendPid());
        } else {
          writer.awaitCompletion(Duration.ofSeconds(10));
        }
        if (readState == ReadState.STREAMED_BEFORE_WINDOW) {
          awaitLogEventFor(app, sink, change, Duration.ofSeconds(10));
        }
        dump =
            request == Request.TABLE
                ? app.submit(DumpScope.TABLE, TABLE_ID, List.of())
                : app.submitFromLiterals(DumpScope.PRIMARY_KEYS, TABLE_ID, List.of("5"));
        worker =
            new Thread(
                () -> {
                  try {
                    app.processPendingRequests(Duration.ofMillis(20));
                  } catch (Throwable failure) {
                    workerFailure.set(failure);
                  }
                },
                "visibility-gap-dump");
        worker.start();
        worker.join(HOLD_OBSERVATION.toMillis());
        finishedDuringHold = !worker.isAlive();
        eventsDuringHold = sink.events();
        System.out.printf(
            "[visibility-gap] case %d %s/%s/%s/%s: request finished during the hold: %s%s%n",
            caseNumber, change, request, hold, readState, finishedDuringHold, gapEvidence);
      } finally {
        try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
            Statement statement = admin.createStatement()) {
          releaseHold(statement);
        }
        if (writer != null) {
          writer.awaitCompletion(Duration.ofSeconds(30));
        }
        if (worker != null) {
          worker.join(Duration.ofSeconds(60).toMillis());
        }
      }
      assertThat(worker.isAlive()).as("dump worker still running after the hold was released").isFalse();
      if (workerFailure.get() != null) {
        throw new AssertionError("dump worker failed", workerFailure.get());
      }
      // The fix waits only when DBLog processed the held change from the log before the window.
      boolean mustWaitForTheHold =
          hold == Hold.ABSENT_STANDBY && readState == ReadState.STREAMED_BEFORE_WINDOW;
      assertThat(finishedDuringHold)
          .as(
              "%s/%s/%s/%s: request finished during the %s hold (expected %s)",
              change,
              request,
              hold,
              readState,
              HOLD_OBSERVATION,
              mustWaitForTheHold ? "to wait for the release" : "to finish during the hold")
          .isEqualTo(!mustWaitForTheHold);
      LiveModePostgresAllTablesConvergenceTests.drainUntilIdle(app);
      assertThat(state(stateStore, dump)).isEqualTo(DumpRequestState.COMPLETED);

      assertThat(staleChunkRows(eventsDuringHold, change))
          .as("chunk rows for id=5 emitted after the %s event that they predate", change)
          .isEmpty();
      assertThat(replay(sink.events()))
          .as("emitted stream replayed after the hold, compared with the source table")
          .isEqualTo(sourceRows());
    }
  }

  /** Chunk rows for id=5 that carry the state from before the held change, emitted after it. */
  private static List<String> staleChunkRows(List<ChangeEvent> events, Change change) {
    List<String> stale = new ArrayList<>();
    boolean changeEmitted = false;
    for (ChangeEvent event : events) {
      if (!event.tableId().equals(TABLE_ID) || !"5".equals(String.valueOf(event.primaryKey().get("id")))) {
        continue;
      }
      if (event.captureOrigin() == CaptureOrigin.LOG && change.matches(event)) {
        changeEmitted = true;
        continue;
      }
      if (changeEmitted && event.captureOrigin() == CaptureOrigin.SELECT) {
        Object name = event.afterRow() == null ? null : event.afterRow().get("name");
        if ("customer-5".equals(String.valueOf(name))) {
          stale.add("SELECT row id=5 name=" + name + " at " + event.sourcePosition().displayValue());
        }
      }
    }
    return stale;
  }

  private static void awaitLogEventFor(
      DbLogApplication<?> app, RecordingSink sink, Change change, Duration timeout) throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      app.drainStreaming(Duration.ofMillis(100));
      boolean seen =
          sink.events().stream()
              .anyMatch(
                  event ->
                      event.tableId().equals(TABLE_ID)
                          && event.captureOrigin() == CaptureOrigin.LOG
                          && "5".equals(String.valueOf(event.primaryKey().get("id")))
                          && change.matches(event));
      if (seen) {
        return;
      }
    }
    throw new AssertionError("DBLog did not emit the held " + change + " from the log within " + timeout);
  }

  private static Map<String, String> replay(List<ChangeEvent> events) {
    Map<String, String> state = new TreeMap<>();
    for (ChangeEvent event : events) {
      if (!event.tableId().equals(TABLE_ID)) {
        continue;
      }
      String id = String.valueOf(event.primaryKey().get("id"));
      switch (event.operationType()) {
        case DELETE -> state.remove(id);
        case INSERT, UPDATE -> state.put(id, String.valueOf(event.afterRow().get("name")));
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

  private static DumpRequestState state(H2RuntimeStateStore stateStore, DumpRequest request) {
    return stateStore.dumpRequests().loadStatus(request.requestId()).orElseThrow().state();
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

  /** Evidence that the held writer is in progress for new snapshots: its xid and a snapshot. */
  private static String gapEvidence(int writerPid) throws SQLException {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT a.backend_xid, a.wait_event, pg_current_snapshot(), "
                    + "(SELECT name FROM public.customers WHERE id = 5) "
                    + "FROM pg_stat_activity a WHERE a.pid = " + writerPid)) {
      resultSet.next();
      return String.format(
          "; writer xid=%s wait_event=%s snapshot=%s visible id=5 name=%s",
          resultSet.getString(1), resultSet.getString(2), resultSet.getString(3), resultSet.getString(4));
    }
  }

  private static int freeLoopbackPort() throws Exception {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }

  private enum Change {
    UPDATE("UPDATE public.customers SET name = 'customer-5-v2' WHERE id = 5"),
    DELETE("DELETE FROM public.customers WHERE id = 5");

    private final String sql;

    Change(String sql) {
      this.sql = sql;
    }

    boolean matches(ChangeEvent event) {
      if (this == DELETE) {
        return event.operationType() == OperationType.DELETE;
      }
      return event.operationType() == OperationType.UPDATE
          && event.afterRow() != null
          && "customer-5-v2".equals(String.valueOf(event.afterRow().get("name")));
    }
  }

  private enum Request {
    TABLE,
    PRIMARY_KEY
  }

  private enum Hold {
    /** Absent synchronous standby; the writer commits with synchronous_commit = on and waits. */
    ABSENT_STANDBY,
    /** Absent synchronous standby configured, but the writer commits locally: no gap. */
    SETTING_ONLY,
    /** No synchronous standby configured at all. */
    NONE
  }

  private enum ReadState {
    /** DBLog emits the held change from the log before the window starts. */
    STREAMED_BEFORE_WINDOW,
    /** The held change is still unread when the window starts; DBLog reads it inside the window. */
    UNREAD_AT_WINDOW
  }

  /** One writer on its own administrator connection, outside DBLog. */
  private static final class Writer {
    private final Thread thread;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile int backendPid;
    private volatile boolean done;

    private Writer(Change change, boolean waitsForStandby) {
      this.thread =
          new Thread(
              () -> {
                try (Connection connection = PostgresLiveE2eSupport.openAdminConnection(source);
                    Statement statement = connection.createStatement()) {
                  statement.execute(
                      "SET synchronous_commit = " + (waitsForStandby ? "on" : "local"));
                  try (ResultSet pid = statement.executeQuery("SELECT pg_backend_pid()")) {
                    pid.next();
                    backendPid = pid.getInt(1);
                  }
                  statement.execute(change.sql);
                } catch (Throwable ex) {
                  failure.set(ex);
                } finally {
                  done = true;
                }
              },
              "visibility-gap-writer");
    }

    static Writer start(Change change, boolean waitsForStandby) {
      Writer writer = new Writer(change, waitsForStandby);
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
