package io.github.aandreakis.dblog.e2e;

import static io.github.aandreakis.dblog.testsupport.DockerAvailabilityGate.assumeDockerIsAvailable;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceAdapter;
import io.github.aandreakis.dblog.controlplane.service.ControlPlaneEventStore;
import io.github.aandreakis.dblog.core.checkpoint.CheckpointFlushPolicy;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestState;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.runtime.bootstrap.DbLogApplication;
import io.github.aandreakis.dblog.runtime.bootstrap.RelationalRuntimeAssembly;
import io.github.aandreakis.dblog.runtime.bootstrap.RelationalRuntimeBootstrap;
import io.github.aandreakis.dblog.runtime.bootstrap.RelationalRuntimeStack;
import io.github.aandreakis.dblog.runtime.observer.RuntimeLoopObserver;
import io.github.aandreakis.dblog.sink.api.ChangeEventSink;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.testsupport.LivePostgresTestContainers;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Natural-load probe for the PostgreSQL commit-visibility gap: no synchronous standby, no forcing.
 *
 * <p>A CPU-limited PostgreSQL serves many writers that increment per-row counters while DBLog dumps
 * the table back to back. Row locks make each key's log order equal its counter order, so a chunk
 * row whose counter is lower than a counter DBLog has already emitted from the log for that key is
 * stale.
 *
 * <p>DBLog runs its production loop ({@code RuntimeRequestPump.runUntilStopped}) on its own thread,
 * as the runtime host does; the test thread submits one TABLE dump at a time and stops submitting
 * at a hard deadline, so the run ends on time under continuous traffic. After the writers stop,
 * the loop keeps streaming until every key's last emitted counter equals the source (bounded by
 * {@link #DRAIN_LIMIT}).
 *
 * <p>The probe prints and stores a summary. With {@code DBLOG_VISIBILITY_STRESS_EXPECT_ZERO=1} it
 * then fails on any stale chunk row or any key whose last emitted counter differs from the source;
 * otherwise it only reports.
 *
 * <p>Opt-in: runs only with {@code DBLOG_VISIBILITY_STRESS=1}. Duration in seconds from
 * {@code DBLOG_VISIBILITY_STRESS_SECONDS} (default 300).
 */
@Tag("integration-docker")
@EnabledIfEnvironmentVariable(named = "DBLOG_VISIBILITY_STRESS", matches = "1")
class LiveModePostgresVisibilityGapStressTests {
  private static final TableId TABLE_ID = new TableId("appdb", "public", "counters");
  private static final int KEYS = 256;
  private static final int WRITERS = 32;
  private static final int CHUNK_SIZE = 64;
  private static final long POSTGRES_NANO_CPUS = 1_500_000_000L;
  private static final Duration DRAIN_LIMIT = Duration.ofSeconds(120);
  private static final Duration LOOP_STOP_LIMIT = Duration.ofSeconds(60);

  @TempDir Path tempDir;

  @Test
  void reportsStaleChunkRowsUnderLoad() throws Exception {
    assumeDockerIsAvailable();
    Duration duration =
        Duration.ofSeconds(
            Long.parseLong(System.getenv().getOrDefault("DBLOG_VISIBILITY_STRESS_SECONDS", "300")));
    PostgreSQLContainer source =
        LivePostgresTestContainers.newDefaultContainer()
            .withCreateContainerCmdModifier(
                command -> command.getHostConfig().withNanoCPUs(POSTGRES_NANO_CPUS));
    source.setPortBindings(List.of("127.0.0.1:" + freeLoopbackPort() + ":5432"));
    source.start();
    try {
      run(source, duration);
    } finally {
      source.stop();
    }
  }

  private void run(PostgreSQLContainer source, Duration duration) throws Exception {
    try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
        Statement statement = admin.createStatement()) {
      PostgresLiveE2eSupport.createRuntimeRole(source, statement);
      statement.execute("CREATE TABLE public.counters (id BIGINT PRIMARY KEY, counter BIGINT NOT NULL)");
      statement.execute("ALTER TABLE public.counters REPLICA IDENTITY FULL");
      statement.execute(
          "INSERT INTO public.counters (id, counter) SELECT g, 0 FROM generate_series(1, " + KEYS + ") g");
      PostgresLiveE2eSupport.transferPublicTableOwnership(statement, "counters");
    }

    RelationalSourceConfig config =
        PostgresLiveE2eSupport.sourceConfig(
            source, "stressSource", List.of("public.counters"), "stress_pub", "stress_slot");
    StaleDetector detector = new StaleDetector();
    PostgresSourceAdapter adapter = new PostgresSourceAdapter();
    AtomicBoolean stop = new AtomicBoolean(false);
    AtomicLong writes = new AtomicLong();
    AtomicReference<Throwable> writerFailure = new AtomicReference<>();
    AtomicReference<Throwable> loopFailure = new AtomicReference<>();
    List<Thread> writers = new ArrayList<>();
    long dumps = 0;
    long failedDumps = 0;
    long started = System.nanoTime();
    boolean expectZero = "1".equals(System.getenv("DBLOG_VISIBILITY_STRESS_EXPECT_ZERO"));
    String summary;
    long staleRows;
    long divergentKeys;
    long selectRows;
    boolean writersStopped = false;
    Map<String, Long> sourceCounters = new HashMap<>();

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("stress-state"))) {
      RelationalRuntimeBootstrap.BootstrappedSession bootstrapped =
          new RelationalRuntimeBootstrap()
              .open(
                  new RelationalRuntimeBootstrap.BootstrapRequest(
                      adapter, config, stateStore, detector));
      @SuppressWarnings("unchecked")
      RelationalRuntimeStack<SourceTransaction<?>> stack =
          (RelationalRuntimeStack<SourceTransaction<?>>)
              RelationalRuntimeAssembly.forBootstrappedSession(
                      bootstrapped,
                      stateStore,
                      adapter.key(),
                      config.sourceId(),
                      CHUNK_SIZE,
                      Duration.ofSeconds(30),
                      Duration.ofMillis(1),
                      CheckpointFlushPolicy.defaults(),
                      RuntimeLoopObserver.noop(),
                      null,
                      NoopTap.INSTANCE);
      try (DbLogApplication<SourceTransaction<?>> app =
          new DbLogApplication<>(
              DbLogApplication.DEFAULT_BOOT_MODE,
              adapter.displayName(),
              config.sourceId(),
              stateStore,
              stack,
              null,
              ControlPlaneEventStore.noop(),
              null,
              adapter.key())) {
        Thread loop =
            new Thread(
                () -> {
                  try {
                    stack.requestPump().runUntilStopped(stack.coordinator(), "stress-streaming");
                  } catch (Throwable failure) {
                    loopFailure.set(failure);
                  }
                },
                "stress-dblog-loop");
        loop.start();
        try {
          for (int i = 0; i < WRITERS; i++) {
            Thread writer =
                new Thread(
                    () -> {
                      try (Connection connection = PostgresLiveE2eSupport.openAdminConnection(source);
                          PreparedStatement update =
                              connection.prepareStatement(
                                  "UPDATE public.counters SET counter = counter + 1 WHERE id = ?")) {
                        while (!stop.get()) {
                          update.setLong(1, 1 + ThreadLocalRandom.current().nextInt(KEYS));
                          update.executeUpdate();
                          writes.incrementAndGet();
                        }
                      } catch (Throwable ex) {
                        writerFailure.compareAndSet(null, ex);
                      }
                    },
                    "stress-writer-" + i);
            writers.add(writer);
            writer.start();
          }

          // Hard deadline: no dump is submitted after it, and a dump still running at the deadline
          // is not waited for here (the loop finishes it while the stream drains).
          long deadline = System.nanoTime() + duration.toNanos();
          while (System.nanoTime() < deadline
              && writerFailure.get() == null
              && loopFailure.get() == null
              && loop.isAlive()) {
            DumpRequest request = app.submit(DumpScope.TABLE, TABLE_ID, List.of());
            while (System.nanoTime() < deadline && loopFailure.get() == null && loop.isAlive()) {
              DumpRequestState state =
                  stateStore
                      .dumpRequests()
                      .loadStatus(request.requestId())
                      .map(status -> status.state())
                      .orElse(null);
              if (state == DumpRequestState.COMPLETED) {
                dumps++;
                break;
              }
              if (state == DumpRequestState.FAILED) {
                failedDumps++;
                break;
              }
              LockSupport.parkNanos(1_000_000L);
            }
          }

          stop.set(true);
          writersStopped = true;
          for (Thread writer : writers) {
            writer.join(Duration.ofSeconds(30).toMillis());
            writersStopped &= !writer.isAlive();
          }

          try (Connection admin = PostgresLiveE2eSupport.openAdminConnection(source);
              Statement statement = admin.createStatement();
              ResultSet rows = statement.executeQuery("SELECT id, counter FROM public.counters")) {
            while (rows.next()) {
              sourceCounters.put(rows.getString(1), rows.getLong(2));
            }
          }
          long drainDeadline = System.nanoTime() + DRAIN_LIMIT.toNanos();
          while (detector.divergentKeys(sourceCounters) > 0
              && System.nanoTime() < drainDeadline
              && loopFailure.get() == null
              && loop.isAlive()) {
            LockSupport.parkNanos(50_000_000L);
          }
        } finally {
          stop.set(true);
          stack.requestPump().requestStop();
          loop.join(LOOP_STOP_LIMIT.toMillis());
          if (loop.isAlive()) {
            throw new AssertionError("DBLog loop did not stop within " + LOOP_STOP_LIMIT);
          }
        }
        // The loop has stopped, so every event it emitted, also from a window still open at the
        // drain, is in the detector before the final values are taken.
        staleRows = detector.staleRows();
        divergentKeys = detector.divergentKeys(sourceCounters);
        selectRows = detector.selectRows();
        summary =
            detector.summary(
                    sourceCounters,
                    dumps,
                    writes.get(),
                    Duration.ofNanos(System.nanoTime() - started))
                + "[visibility-stress] failedDumps=" + failedDumps
                + " writersStopped=" + writersStopped
                + " loopFailure=" + loopFailure.get() + '\n';
        System.out.println(summary);
        Path out = Path.of("build", "visibility-stress");
        Files.createDirectories(out);
        Files.writeString(out.resolve("summary-" + System.currentTimeMillis() + ".txt"), summary);
      }
    }
    assertThat(writerFailure.get()).as("writer failure").isNull();
    if (loopFailure.get() != null) {
      throw new AssertionError("DBLog loop failed", loopFailure.get());
    }
    assertThat(writersStopped).as("all writers stopped before the source was read").isTrue();
    if (expectZero) {
      assertThat(dumps).as("completed dumps (strict mode must exercise dumps)").isPositive();
      assertThat(selectRows).as("chunk rows emitted (strict mode must exercise windows)").isPositive();
      assertThat(failedDumps).as("failed dump requests").isZero();
      assertThat(staleRows).as("stale chunk rows (DBLOG_VISIBILITY_STRESS_EXPECT_ZERO=1)").isZero();
      assertThat(divergentKeys)
          .as("keys whose last emitted counter differs from the source after the drain")
          .isZero();
    }
  }

  private static int freeLoopbackPort() throws Exception {
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }

  /** Watches the emitted stream for chunk rows older than a counter already emitted from the log. */
  private static final class StaleDetector implements ChangeEventSink {
    private final Map<String, Long> maxLogCounter = new HashMap<>();
    private final Map<String, Long> lastCounter = new HashMap<>();
    private final Map<String, Boolean> lastWasStaleSelect = new HashMap<>();
    private final Map<Long, Long> staleByLag = new HashMap<>();
    private final List<String> samples = new ArrayList<>();
    private long logRows;
    private long selectRows;
    private long staleRows;
    private long batchesWithSelectRows;
    private long batchesWithStaleRows;

    @Override
    public synchronized void appendEvents(List<ChangeEvent> batch) {
      boolean sawSelect = false;
      boolean sawStale = false;
      for (ChangeEvent event : batch) {
        if (!event.tableId().equals(TABLE_ID) || event.afterRow() == null) {
          continue;
        }
        String id = String.valueOf(event.primaryKey().get("id"));
        long counter = new BigDecimal(String.valueOf(event.afterRow().get("counter"))).longValueExact();
        lastCounter.put(id, counter);
        if (event.captureOrigin() == CaptureOrigin.LOG) {
          logRows++;
          maxLogCounter.merge(id, counter, Math::max);
          lastWasStaleSelect.put(id, false);
          continue;
        }
        selectRows++;
        sawSelect = true;
        Long max = maxLogCounter.get(id);
        boolean stale = max != null && counter < max;
        lastWasStaleSelect.put(id, stale);
        if (stale) {
          staleRows++;
          sawStale = true;
          staleByLag.merge(max - counter, 1L, Long::sum);
          if (samples.size() < 20) {
            samples.add(
                "id=" + id + " chunk counter=" + counter + " already emitted from log=" + max
                    + " at " + event.sourcePosition().displayValue());
          }
        }
      }
      if (sawSelect) {
        batchesWithSelectRows++;
      }
      if (sawStale) {
        batchesWithStaleRows++;
      }
    }

    synchronized long staleRows() {
      return staleRows;
    }

    synchronized long selectRows() {
      return selectRows;
    }

    /** Keys whose last emitted counter is missing or differs from the source counter. */
    synchronized long divergentKeys(Map<String, Long> sourceCounters) {
      long divergent = 0;
      for (Map.Entry<String, Long> entry : sourceCounters.entrySet()) {
        Long emitted = lastCounter.get(entry.getKey());
        if (emitted == null || !emitted.equals(entry.getValue())) {
          divergent++;
        }
      }
      return divergent;
    }

    synchronized String summary(
        Map<String, Long> sourceCounters, long dumps, long writes, Duration elapsed) {
      long divergent = divergentKeys(sourceCounters);
      long lastEventStale = 0;
      for (Map.Entry<String, Long> entry : sourceCounters.entrySet()) {
        if (Boolean.TRUE.equals(lastWasStaleSelect.get(entry.getKey()))) {
          lastEventStale++;
        }
      }
      StringBuilder out = new StringBuilder();
      out.append("[visibility-stress] elapsed=").append(elapsed.toSeconds()).append("s")
          .append(" writers=").append(WRITERS).append(" keys=").append(KEYS)
          .append(" chunkSize=").append(CHUNK_SIZE).append(" postgresCpus=1.5\n");
      out.append("[visibility-stress] writes=").append(writes).append(" dumps=").append(dumps)
          .append(" logRows=").append(logRows).append(" selectRows=").append(selectRows).append('\n');
      out.append("[visibility-stress] staleSelectRows=").append(staleRows)
          .append(" windowsWithSelectRows=").append(batchesWithSelectRows)
          .append(" windowsWithStaleRows=").append(batchesWithStaleRows).append('\n');
      out.append("[visibility-stress] staleByLag=").append(staleByLag).append('\n');
      out.append("[visibility-stress] keysWhoseLastEventIsStale=").append(lastEventStale)
          .append(" keysDivergingFromSourceAfterDrain=").append(divergent).append('\n');
      for (String sample : samples) {
        out.append("[visibility-stress] sample ").append(sample).append('\n');
      }
      return out.toString();
    }
  }
}
