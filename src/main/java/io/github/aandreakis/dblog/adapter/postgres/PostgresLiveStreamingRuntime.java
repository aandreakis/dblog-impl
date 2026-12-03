package io.github.aandreakis.dblog.adapter.postgres;

import io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWork;
import io.github.aandreakis.dblog.adapter.api.ConnectionBoundChunkReader;
import io.github.aandreakis.dblog.adapter.api.HeartbeatMetadataWriter;
import io.github.aandreakis.dblog.adapter.api.RuntimeStatusInspectable;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceSqlWork;
import io.github.aandreakis.dblog.adapter.api.WatermarkMetadataWriter;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowWork;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresTransactionStreamingSession;
import io.github.aandreakis.dblog.adapter.postgres.internal.PostgresVisibilityGuard;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.runtime.sql.SourceFlowControlSnapshot;
import io.github.aandreakis.dblog.tap.Tap;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * First true stream-fed PostgreSQL runtime path.
 *
 * <p>Unlike the buffered inspection shell, this runtime reads committed transactions from a live
 * pgoutput session collaborator instead of manual enqueue calls.
 *
 * <h2>Commit visibility</h2>
 *
 * <p>On a PostgreSQL primary a transaction can reach the log before new snapshots see it. Every
 * source read made for a dump or repair ({@link #executeChunkRead}, {@link
 * #executeWithinWatermarkWindow}) therefore runs only after the {@link PostgresVisibilityGuard}
 * confirms that every transaction that changed the read's table is visible: those this runtime
 * processed with a row change, and those holding a write lock at this runtime's first guarded read
 * (read from {@code pg_locks}, each with the tables it locked). In a window the low watermark
 * carries the snapshot of its own UPDATE when a check is needed, so a passing check costs no extra
 * round trip. A failed check throws {@link
 * io.github.aandreakis.dblog.adapter.api.SourceVisibilityPendingException} before the read: no
 * rows are read, no high watermark is written, and a written low watermark stays behind as an
 * orphan token of this run that the next window drains.
 */
public final class PostgresLiveStreamingRuntime
    implements WatermarkWindowRuntime<PostgresPgoutputTransaction>,
        RuntimeStatusInspectable,
        MeterBinder {
  private static final Logger log = LoggerFactory.getLogger(PostgresLiveStreamingRuntime.class);
  private static final Duration DEFAULT_KEEPALIVE_INTERVAL = Duration.ofSeconds(5);

  private final String runId;
  private final Connection sqlConnection;
  private final Connection replicationConnection;
  private final String sourceId;
  private final String sourceStreamId;
  private final PostgresSourceCheckpointStore checkpointStore;
  private final WatermarkMetadataWriter watermarkWriter;
  private final HeartbeatMetadataWriter heartbeatWriter;
  private final PostgresTransactionStreamingSession session;
  private final PostgresVisibilityGuard visibilityGuard;
  private final Tap tap;
  private final Duration keepaliveInterval;
  private boolean metadataInitialized;

  /**
   * Best-effort in-process cache of when the next heartbeat is due, used only to skip a DB
   * round-trip through {@link HeartbeatMetadataWriter#writeHeartbeatIfDue} when we already know
   * the minimum interval has not elapsed. The authoritative rate limit is enforced by
   * {@link HeartbeatMetadataWriter#writeHeartbeatIfDue} reading the last heartbeat timestamp from
   * {@code dblog_meta.heartbeats}; after a process restart this field is {@code null} and the
   * first call delegates to the DB writer, which may elect not to write if the previous run's
   * heartbeat is still within the minimum interval.
   */
  private Instant nextHeartbeatDueAt;

  public PostgresLiveStreamingRuntime(
      Connection sqlConnection,
      Connection replicationConnection,
      String sourceId,
      String sourceStreamId,
      PostgresSourceCheckpointStore checkpointStore,
      WatermarkMetadataWriter watermarkWriter,
      HeartbeatMetadataWriter heartbeatWriter,
      PostgresTransactionStreamingSession session,
      PostgresVisibilityGuard visibilityGuard,
      Tap tap) {
    this(
        UUID.randomUUID().toString(),
        sqlConnection,
        replicationConnection,
        sourceId,
        sourceStreamId,
        checkpointStore,
        watermarkWriter,
        heartbeatWriter,
        session,
        visibilityGuard,
        tap);
  }

  public PostgresLiveStreamingRuntime(
      String runId,
      Connection sqlConnection,
      Connection replicationConnection,
      String sourceId,
      String sourceStreamId,
      PostgresSourceCheckpointStore checkpointStore,
      WatermarkMetadataWriter watermarkWriter,
      HeartbeatMetadataWriter heartbeatWriter,
      PostgresTransactionStreamingSession session,
      PostgresVisibilityGuard visibilityGuard,
      Tap tap) {
    this(
        runId,
        sqlConnection,
        replicationConnection,
        sourceId,
        sourceStreamId,
        checkpointStore,
        watermarkWriter,
        heartbeatWriter,
        session,
        visibilityGuard,
        tap,
        DEFAULT_KEEPALIVE_INTERVAL);
  }

  public PostgresLiveStreamingRuntime(
      String runId,
      Connection sqlConnection,
      Connection replicationConnection,
      String sourceId,
      String sourceStreamId,
      PostgresSourceCheckpointStore checkpointStore,
      WatermarkMetadataWriter watermarkWriter,
      HeartbeatMetadataWriter heartbeatWriter,
      PostgresTransactionStreamingSession session,
      PostgresVisibilityGuard visibilityGuard,
      Tap tap,
      Duration keepaliveInterval) {
    this.runId = requireNonBlank(runId, "runId");
    this.sqlConnection = Objects.requireNonNull(sqlConnection, "sqlConnection");
    this.replicationConnection = Objects.requireNonNull(replicationConnection, "replicationConnection");
    this.sourceId = requireNonBlank(sourceId, "sourceId");
    this.sourceStreamId = requireNonBlank(sourceStreamId, "sourceStreamId");
    this.checkpointStore = Objects.requireNonNull(checkpointStore, "checkpointStore");
    this.watermarkWriter = Objects.requireNonNull(watermarkWriter, "watermarkWriter");
    this.heartbeatWriter = Objects.requireNonNull(heartbeatWriter, "heartbeatWriter");
    this.session = Objects.requireNonNull(session, "session");
    this.visibilityGuard = Objects.requireNonNull(visibilityGuard, "visibilityGuard");
    this.tap = Objects.requireNonNull(tap, "tap");
    this.keepaliveInterval = Objects.requireNonNull(keepaliveInterval, "keepaliveInterval");
    if (keepaliveInterval.isNegative()) {
      throw new IllegalArgumentException("keepaliveInterval must not be negative");
    }
  }

  /** Runs SQL on the runtime's connection without the commit-visibility check. */
  public <T> T executeSqlWork(SourceSqlWork<T> work) throws SQLException {
    return Objects.requireNonNull(work, "work").execute(sqlConnection);
  }

  /**
   * Low watermark, read, high watermark. The read runs only after the commit-visibility check
   * passes; when U is not empty the low watermark returns its own snapshot for the check.
   */
  public <T> WatermarkWindowResult<T> executeWithinWatermarkWindow(WatermarkWindowWork<T> work)
      throws SQLException {
    return executeWithinWatermarkWindow(null, work);
  }

  /**
   * Low watermark, read, high watermark, as {@link #executeWithinWatermarkWindow(WatermarkWindowWork)};
   * the check waits only for transactions that changed one of {@code readTables} ({@code null}: any).
   */
  private <T> WatermarkWindowResult<T> executeWithinWatermarkWindow(
      Set<TableId> readTables, WatermarkWindowWork<T> work) throws SQLException {
    Objects.requireNonNull(work, "work");
    ensureMetadataInitialized();
    ensureCaptured();
    WatermarkWindow window = new WatermarkWindow(WatermarkToken.random(), WatermarkToken.random());
    if (!visibilityGuard.hasUnconfirmed(readTables)) {
      watermarkWriter.writeWatermark(sqlConnection, runId, window.low());
      tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, window.low());
      // Nothing to wait for: the check passes without a query; this also resets its failure count.
      visibilityGuard.awaitVisible(
          sqlConnection, null, readTables, session::sendKeepaliveStatus);
    } else {
      String lowWatermarkSnapshot =
          visibilityGuard.writeWatermarkReturningSnapshot(sqlConnection, runId, window.low());
      tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, window.low());
      visibilityGuard.awaitVisible(
          sqlConnection, lowWatermarkSnapshot, readTables, session::sendKeepaliveStatus);
    }
    T value = executeWithReplicationKeepalive(() -> work.execute(sqlConnection, window));
    watermarkWriter.writeWatermark(sqlConnection, runId, window.high());
    tap.onWatermarkWritten(Tap.WatermarkLevel.HIGH, window.high());
    return new WatermarkWindowResult<>(value, window);
  }

  @Override
  public String currentRunId() {
    return runId;
  }

  /** A dump or repair read outside a window (upper bound, remaining work), after the check. */
  @Override
  public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work)
      throws SQLException {
    Objects.requireNonNull(table, "table");
    ensureCaptured();
    visibilityGuard.awaitVisible(
        sqlConnection, null, Set.of(table), session::sendKeepaliveStatus);
    return executeWithReplicationKeepalive(
        () ->
            executeSqlWork(
                connection -> work.execute(new ConnectionBoundChunkReader(connection, reader))));
  }

  private <T> T executeWithReplicationKeepalive(SqlCallable<T> action) throws SQLException {
    AtomicBoolean keepaliveHealthy = new AtomicBoolean(session.sendKeepaliveStatus());
    Thread keepaliveThread = null;
    AtomicBoolean finished = new AtomicBoolean(false);
    if (keepaliveHealthy.get() && !keepaliveInterval.isZero()) {
      long intervalMillis = Math.max(1L, keepaliveInterval.toMillis());
      keepaliveThread =
          Thread.ofVirtual()
              .name("dblog-pg-keepalive-" + sourceId)
              .start(
                  () -> {
                    while (!finished.get()) {
                      try {
                        Thread.sleep(intervalMillis);
                      } catch (InterruptedException interrupted) {
                        return;
                      }
                      if (finished.get()) {
                        return;
                      }
                      try {
                        if (!session.sendKeepaliveStatus()) {
                          keepaliveHealthy.set(false);
                          return;
                        }
                      } catch (RuntimeException keepaliveFailure) {
                        keepaliveHealthy.set(false);
                        log.warn(
                            "PostgreSQL replication keepalive background tick failed sourceId={}",
                            sourceId,
                            keepaliveFailure);
                        return;
                      }
                    }
                  });
    }
    Throwable primaryFailure = null;
    try {
      return action.call();
    } catch (Throwable ex) {
      primaryFailure = ex;
      throw ex;
    } finally {
      finished.set(true);
      if (keepaliveThread != null) {
        keepaliveThread.interrupt();
        joinUninterruptibly(keepaliveThread);
      }
      if (keepaliveHealthy.get()) {
        try {
          session.sendKeepaliveStatus();
        } catch (RuntimeException postWorkFailure) {
          if (primaryFailure != null) {
            primaryFailure.addSuppressed(postWorkFailure);
          } else {
            throw postWorkFailure;
          }
        }
      }
    }
  }

  private static void joinUninterruptibly(Thread thread) {
    boolean interrupted = false;
    while (thread.isAlive()) {
      try {
        thread.join();
      } catch (InterruptedException ex) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  @FunctionalInterface
  private interface SqlCallable<T> {
    T call() throws SQLException;
  }

  @Override
  public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
      TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work)
      throws SQLException {
    Objects.requireNonNull(table, "table");
    return executeWithinWatermarkWindow(
        Set.of(table),
        (connection, window) ->
            work.execute(new ConnectionBoundChunkReader(connection, reader), window));
  }

  /** The capture, once per runtime instance. */
  private void ensureCaptured() throws SQLException {
    visibilityGuard.ensureCaptured(sqlConnection);
  }

  @Override
  public Optional<PostgresPgoutputTransaction> readPendingTransaction() throws SQLException {
    visibilityGuard.pruneIfOversized(sqlConnection);
    Optional<PostgresPgoutputTransaction> transaction = session.readPendingTransaction();
    if (transaction.isPresent()) {
      Set<TableId> changedTables = rowChangeTables(transaction.orElseThrow());
      if (!changedTables.isEmpty()) {
        visibilityGuard.recordProcessed(transaction.orElseThrow().transactionXid(), changedTables);
      }
    }
    return transaction;
  }

  /**
   * Persists the local durable checkpoint first, maps tracked IDs to 64 bits while the slot still
   * protects them, and sends slot feedback only after mapping succeeds on this handle.
   */
  @Override
  public void acknowledge(PostgresPgoutputTransaction transaction) throws SQLException {
    PostgresLsn durableCheckpoint = session.persistDurableCheckpoint(transaction);
    visibilityGuard.mapBeforeAcknowledge(sqlConnection);
    session.sendSlotFeedback(durableCheckpoint);
  }

  /**
   * Emits a heartbeat row if the minimum interval has elapsed. The {@link #nextHeartbeatDueAt}
   * field is a best-effort in-process cache that lets us short-circuit when we already know a
   * write is not due; it is <em>not</em> the authoritative throttle. The canonical rate limit
   * is enforced by {@link HeartbeatMetadataWriter#writeHeartbeatIfDue(Connection, String, String,
   * Instant, Duration)}, which inspects the last persisted heartbeat timestamp on every call.
   * Consequently, after a process restart the first call will delegate to the DB writer even
   * though {@code nextHeartbeatDueAt} is {@code null}, and the writer may skip the write if the
   * previous run's heartbeat is still within the minimum interval.
   */
  @Override
  public boolean emitHeartbeatIfDue(Instant heartbeatTime, Duration minimumInterval)
      throws SQLException {
    Objects.requireNonNull(heartbeatTime, "heartbeatTime");
    Duration requiredMinimumInterval = requirePositive(minimumInterval, "minimumInterval");
    if (nextHeartbeatDueAt != null && heartbeatTime.isBefore(nextHeartbeatDueAt)) {
      return false;
    }
    ensureMetadataInitialized();
    boolean written =
        heartbeatWriter.writeHeartbeatIfDue(
            sqlConnection, runId, sourceStreamId, heartbeatTime, requiredMinimumInterval);
    if (written) {
      nextHeartbeatDueAt = heartbeatTime.plus(requiredMinimumInterval);
      visibilityGuard.pruneIfUnconfirmed(sqlConnection);
    }
    return written;
  }

  @Override
  public void bindTo(MeterRegistry registry) {
    visibilityGuard.bindMetrics(registry);
  }

  /** Number of tracked transactions not yet confirmed visible (U's size). */
  public int unconfirmedTransactionCount() {
    return visibilityGuard.unconfirmedCount();
  }

  @Override
  public List<TableSchema> currentCapturedSchemas() {
    return session.currentCapturedSchemas();
  }

  @Override
  public void updateCapturedSchema(TableSchema schema) {
    session.updateCapturedSchema(schema);
  }

  @Override
  public String lastAcknowledgedCheckpointDisplayValue() {
    return checkpointStore.load(sourceId).map(PostgresLsn::displayValue).orElse(null);
  }

  @Override
  public int pendingTransactionCount() {
    // pgoutput is consumed via direct-poll: the orchestrator reads the replication stream on
    // demand rather than through an intermediate staging queue. There is no "pending" to
    // count, so this adapter returns the {@link RuntimeStatusInspectable#pendingTransactionCount
    // "unknown / not applicable"} sentinel ({@code -1}). See also
    // {@link #sourceFlowControlSnapshot()}, which reports {@link
    // SourceFlowControlSnapshot.Mode#DIRECT_POLL}.
    return -1;
  }

  @Override
  public int capturedTableCount() {
    return currentCapturedSchemas().size();
  }

  @Override
  public SourceFlowControlSnapshot sourceFlowControlSnapshot() {
    return session.sourceFlowControlSnapshot();
  }

  @Override
  public void close() throws Exception {
    Exception firstFailure = null;
    try {
      session.close();
    } catch (Exception failure) {
      firstFailure = failure;
    }
    try {
      replicationConnection.close();
    } catch (Exception failure) {
      if (firstFailure != null) {
        firstFailure.addSuppressed(failure);
      } else {
        firstFailure = failure;
      }
    }
    try {
      sqlConnection.close();
    } catch (Exception failure) {
      if (firstFailure != null) {
        firstFailure.addSuppressed(failure);
      } else {
        firstFailure = failure;
      }
    }
    if (firstFailure != null) {
      throw firstFailure;
    }
  }

  /**
   * The tables of the transaction's row changes, by the {@code isControlEvent} rule of the streaming
   * pump: any event other than a watermark or heartbeat.
   */
  private static Set<TableId> rowChangeTables(PostgresPgoutputTransaction transaction) {
    Set<TableId> tables = new HashSet<>(2);
    for (ChangeEvent event : transaction.events()) {
      if (event.operationType() != OperationType.WATERMARK
          && event.operationType() != OperationType.HEARTBEAT) {
        tables.add(event.tableId());
      }
    }
    return tables;
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private void ensureMetadataInitialized() throws SQLException {
    if (metadataInitialized) {
      return;
    }
    watermarkWriter.ensureMetadataTable(sqlConnection);
    heartbeatWriter.ensureHeartbeatTable(sqlConnection);
    metadataInitialized = true;
  }

  private static Duration requirePositive(Duration value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isZero() || value.isNegative()) {
      throw new IllegalArgumentException(name + " must be > 0");
    }
    return value;
  }
}
