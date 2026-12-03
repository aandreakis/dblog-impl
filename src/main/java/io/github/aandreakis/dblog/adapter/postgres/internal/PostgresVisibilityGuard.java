package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.adapter.api.SourceVisibilityPendingException;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.sql.Connection;
import java.sql.SQLException;
import io.github.aandreakis.dblog.core.model.TableId;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Commit-visibility check for the dump and repair reads of one PostgreSQL runtime instance.
 *
 * <p>On a PostgreSQL primary a transaction reaches the logical stream once its commit record is
 * flushed, but new snapshots see it only after it leaves the ProcArray. A chunk read in that gap
 * misses a change the runtime has already processed from the log. The guard keeps the
 * <em>unconfirmed set</em> U, each entry with the tables of its row changes, and lets a read of a
 * table run only when no entry of U wrote that table. Only such a transaction can make a chunk row
 * stale: the reconciler removes a buffered row only for a log event of the same table and key.
 *
 * <ul>
 *   <li><b>Tracking.</b> Every processed transaction with at least one row change is added with
 *       its 32-bit id, its tables and the time it was first seen. At the first snapshot after that,
 *       the id is mapped to its 64-bit id ({@link PostgresSnapshot#toFullTransactionId}); from then
 *       on ids are compared exactly. An entry leaves U when a snapshot shows its transaction
 *       finished; on a primary it then stays finished in every later snapshot.
 *   <li><b>Capture.</b> Once per runtime instance, before its first guarded read, the guard takes a
 *       snapshot and reads {@code pg_locks}. A transaction keeps the lock on its own id, and a lock
 *       on every table it wrote, until after it has left the ProcArray. So a transaction that
 *       committed before the stream's start point and is still invisible is listed there with its
 *       tables; the guard adds every listed transaction that holds a write lock on a table of the
 *       current database and that the snapshot does not show finished, with those tables. Captured
 *       tables are leaf tables (the runtime refuses partitioned tables and inheritance parents at
 *       start), so a transaction that wrote a captured table holds a lock on that table itself. A
 *       transaction that commits later is streamed and tracked.
 *   <li><b>Check.</b> With entries of U on the read's tables, the guard prunes U with a snapshot
 *       taken after log reading paused (the low watermark's own snapshot, or a standalone one) and,
 *       if such entries remain, polls standalone snapshots (1 ms doubling to 50 ms) without reading
 *       the log, so U can only shrink. The poll budget is {@code min(C, 1 s * 2^k)}, where k counts
 *       the consecutive failed checks of this runtime and C is {@code min(20 s, (wal_sender_timeout
 *       - status interval) / 2)}, and 0 when that is negative (no polling); no status update is
 *       sent while polling, so C bounds the polling part of the silence the server sees (the rest
 *       of the window adds to it, as without the check). Such an entry pending longer than C is
 *       stuck: the check then fails at once. A failed check throws {@link
 *       SourceVisibilityPendingException} and the read does not run. A passing check, also one with
 *       nothing to wait for, resets k.
 *   <li><b>Mapping before acknowledgement.</b> Before the runtime acknowledges a position, every
 *       entry still holding its 32-bit id is mapped to its 64-bit id: against the latest snapshot
 *       if that snapshot is at most 10 s old, else against a new one. Until a transaction is
 *       acknowledged, the replication slot holds back the server's wraparound limit, so fewer than
 *       2^31 ids are assigned after it; the mapping, the id nearest the reference's {@code xmax},
 *       is therefore exact, however long the loop paused before.
 *   <li><b>Pruning outside checks.</b> After each heartbeat write, and whenever U passes 100,000
 *       entries, the runtime prunes U with a standalone snapshot.
 * </ul>
 *
 * <p>Not thread-safe; owned by the runtime's single loop thread.
 */
public final class PostgresVisibilityGuard {
  private static final Logger log = LoggerFactory.getLogger(PostgresVisibilityGuard.class);
  private static final Map<MeterRegistry, AtomicLong> UNCONFIRMED_GAUGES =
      Collections.synchronizedMap(new WeakHashMap<>());

  static final int PRUNE_SIZE_THRESHOLD = 100_000;
  static final Duration MAX_CHECK_LIMIT = Duration.ofSeconds(20);
  static final long REFERENCE_MAX_AGE_NANOS = TimeUnit.SECONDS.toNanos(10);
  static final long INITIAL_POLL_BUDGET_NANOS = TimeUnit.SECONDS.toNanos(1);
  static final long INITIAL_POLL_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
  static final long MAX_POLL_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(50);
  private static final long LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30);
  private static final int MAX_PENDING_IN_EXCEPTION = 10;
  private static final int INITIAL_CAPACITY = 16;

  private final PostgresVisibilityProbe probe;
  private final Duration statusInterval;
  private final LongSupplier nanoClock;
  private final Sleeper sleeper;

  /** Entry ids: the 64-bit id when {@code mapped[i]}, else the unsigned 32-bit id from BEGIN. */
  private long[] ids = new long[INITIAL_CAPACITY];
  private boolean[] mapped = new boolean[INITIAL_CAPACITY];
  private long[] pendingSinceNanos = new long[INITIAL_CAPACITY];
  /** Per entry: null (any table), one {@link TableId}, or a set of them. */
  private Object[] tables = new Object[INITIAL_CAPACITY];
  private int size;
  private int sizePruneThreshold = PRUNE_SIZE_THRESHOLD;

  private boolean captured;
  private long checkLimitNanos;
  /** Index of the first entry that may still hold its 32-bit id; -1 when every entry is mapped. */
  private int firstUnmapped = -1;
  /** The latest snapshot seen, the reference for mapping before acknowledgement. */
  private PostgresSnapshot referenceSnapshot;
  private long referenceAtNanos;
  private int consecutiveFailedChecks;
  private boolean failureLogged;
  private long failureLoggedAtNanos;

  private Counter failedChecks;
  private Timer checkDuration;
  private AtomicLong unconfirmedGauge;

  public PostgresVisibilityGuard(PostgresVisibilityProbe probe, Duration statusInterval) {
    this(probe, statusInterval, System::nanoTime, Sleeper.threadSleep());
  }

  PostgresVisibilityGuard(
      PostgresVisibilityProbe probe,
      Duration statusInterval,
      LongSupplier nanoClock,
      Sleeper sleeper) {
    this.probe = Objects.requireNonNull(probe, "probe");
    this.statusInterval = Objects.requireNonNull(statusInterval, "statusInterval");
    if (statusInterval.isNegative()) {
      throw new IllegalArgumentException("statusInterval must not be negative");
    }
    this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
  }

  /**
   * C: the longest a check polls, and the age after which a pending entry counts as stuck. {@code
   * min(20 s, (wal_sender_timeout - status interval) / 2)}, 0 when that is negative, and 20 s when
   * the server disables {@code wal_sender_timeout}.
   */
  static Duration checkLimit(Duration walSenderTimeout, Duration statusInterval) {
    Duration limit = MAX_CHECK_LIMIT;
    if (!walSenderTimeout.isZero()) {
      Duration half = walSenderTimeout.minus(statusInterval).dividedBy(2);
      if (half.compareTo(limit) < 0) {
        limit = half;
      }
    }
    return limit.isNegative() ? Duration.ZERO : limit;
  }

  /** Track a processed transaction (32-bit id from BEGIN) with at least one row change, of any table. */
  public void recordProcessed(long transactionId32) {
    recordProcessed(transactionId32, null);
  }

  /**
   * Track a processed transaction (32-bit id from BEGIN) with the tables of its row changes; {@code
   * null} or empty counts for every table.
   */
  public void recordProcessed(long transactionId32, Set<TableId> changedTables) {
    if (transactionId32 < 0 || transactionId32 > 0xFFFF_FFFFL) {
      throw new IllegalArgumentException(
          "32-bit transaction id must be in [0, 2^32): " + transactionId32);
    }
    add(transactionId32, false, nanoClock.getAsLong(), tablesValue(changedTables));
    publishSize();
  }

  public boolean hasUnconfirmed() {
    return size > 0;
  }

  /** Whether an entry of U wrote one of the given tables ({@code null}: any table). */
  public boolean hasUnconfirmed(Collection<TableId> readTables) {
    return relevantCount(readTables) > 0;
  }

  public int unconfirmedCount() {
    return size;
  }

  /** Whether this runtime instance has already run its capture. */
  public boolean captured() {
    return captured;
  }

  /**
   * Runs the capture once per runtime instance (see the class Javadoc) and reads {@code
   * wal_sender_timeout} for C. A failure leaves the capture to be retried by the next guarded read.
   */
  public void ensureCaptured(Connection connection) throws SQLException {
    if (captured) {
      return;
    }
    Duration walSenderTimeout = probe.walSenderTimeout(connection);
    PostgresSnapshot snapshot = currentSnapshot(connection);
    prune(snapshot);
    Map<Long, Set<TableId>> writers = probe.runningWriters(connection);
    long now = nanoClock.getAsLong();
    int added = 0;
    for (Map.Entry<Long, Set<TableId>> writer : writers.entrySet()) {
      long id = snapshot.toFullTransactionId(writer.getKey());
      if (!writer.getValue().isEmpty() && !snapshot.isFinished(id)) {
        add(id, true, now, tablesValue(writer.getValue()));
        added++;
      }
    }
    checkLimitNanos = checkLimit(walSenderTimeout, statusInterval).toNanos();
    captured = true;
    publishSize();
    if (added > 0) {
      log.info(
          "PostgreSQL visibility capture found {} running transaction(s) holding write locks;"
              + " dump or repair reads of the tables they wrote wait until they end. snapshot={}",
          added,
          snapshot);
    }
  }

  /** Writes a window's low watermark and returns that UPDATE statement's snapshot. */
  public String writeWatermarkReturningSnapshot(
      Connection connection, String runId, WatermarkToken token) throws SQLException {
    return probe.writeWatermarkReturningSnapshot(connection, runId, token);
  }

  /**
   * Returns when every tracked transaction is visible to new snapshots; otherwise throws {@link
   * SourceVisibilityPendingException}. Never reads the log.
   *
   * @param firstSnapshot the text of a snapshot already taken after log reading paused (the low
   *     watermark's own snapshot), or {@code null} to start with a standalone snapshot
   */
  public void awaitVisible(Connection connection, String firstSnapshot) throws SQLException {
    awaitVisible(connection, firstSnapshot, null);
  }

  /**
   * Returns when every tracked transaction that wrote one of {@code readTables} is visible to new
   * snapshots; otherwise throws {@link SourceVisibilityPendingException}. Never reads the log.
   *
   * @param firstSnapshot the text of a snapshot already taken after log reading paused (the low
   *     watermark's own snapshot), or {@code null} to start with a standalone snapshot
   * @param readTables the tables the read selects from; {@code null} for every table
   */
  public void awaitVisible(
      Connection connection, String firstSnapshot, Collection<TableId> readTables)
      throws SQLException {
    awaitVisible(connection, firstSnapshot, readTables, null);
  }

  /**
   * Returns when every tracked transaction that wrote one of {@code readTables} is visible to new
   * snapshots; otherwise throws {@link SourceVisibilityPendingException}. Never reads the log.
   * When {@code keepaliveAction} is provided, invokes it before and periodically during polling
   * waits so tight {@code wal_sender_timeout} settings do not drop the replication connection.
   */
  public void awaitVisible(
      Connection connection,
      String firstSnapshot,
      Collection<TableId> readTables,
      Runnable keepaliveAction)
      throws SQLException {
    if (relevantCount(readTables) == 0) {
      consecutiveFailedChecks = 0;
      return;
    }
    long startedAt = nanoClock.getAsLong();
    try {
      if (firstSnapshot != null) {
        prune(PostgresSnapshot.parse(firstSnapshot));
        if (relevantCount(readTables) == 0) {
          passed();
          return;
        }
      }
      prune(currentSnapshot(connection));
      if (relevantCount(readTables) == 0) {
        passed();
        return;
      }
      long pollStartedAt = nanoClock.getAsLong();
      long stuckAgeNanos = oldestPendingAgeNanos(pollStartedAt, readTables);
      if (stuckAgeNanos > checkLimitNanos) {
        if (keepaliveAction != null) {
          keepaliveAction.run();
        }
        throw failed(pollStartedAt, true, readTables);
      }
      long lastKeepaliveAt = pollStartedAt;
      long keepaliveIntervalNanos = keepaliveIntervalNanos();
      if (keepaliveAction != null) {
        keepaliveAction.run();
      }
      long budgetNanos = pollBudgetNanos();
      long intervalNanos = INITIAL_POLL_INTERVAL_NANOS;
      while (true) {
        long now = nanoClock.getAsLong();
        long remainingNanos = budgetNanos - (now - pollStartedAt);
        if (remainingNanos <= 0) {
          throw failed(now, false, readTables);
        }
        try {
          sleeper.sleepNanos(Math.min(intervalNanos, remainingNanos));
        } catch (InterruptedException interrupted) {
          // An interrupt asks the loop thread to stop; it is not a visibility failure.
          Thread.currentThread().interrupt();
          throw new IllegalStateException(
              "Interrupted while waiting for PostgreSQL commit visibility", interrupted);
        }
        intervalNanos = Math.min(intervalNanos * 2, MAX_POLL_INTERVAL_NANOS);
        long afterSleep = nanoClock.getAsLong();
        if (keepaliveAction != null && afterSleep - lastKeepaliveAt >= keepaliveIntervalNanos) {
          keepaliveAction.run();
          lastKeepaliveAt = afterSleep;
        }
        prune(currentSnapshot(connection));
        if (relevantCount(readTables) == 0) {
          passed();
          return;
        }
      }
    } finally {
      if (checkDuration != null) {
        checkDuration.record(nanoClock.getAsLong() - startedAt, TimeUnit.NANOSECONDS);
      }
    }
  }

  private long keepaliveIntervalNanos() {
    long halfStatus = statusInterval.toNanos() / 2L;
    if (halfStatus <= 0L) {
      return TimeUnit.SECONDS.toNanos(1);
    }
    return Math.max(TimeUnit.MILLISECONDS.toNanos(100), halfStatus);
  }

  /** Prunes U with a standalone snapshot when U is not empty (after a heartbeat write). */
  public void pruneIfUnconfirmed(Connection connection) throws SQLException {
    if (size > 0) {
      prune(currentSnapshot(connection));
    }
  }

  /** Prunes U with a standalone snapshot when U has passed 100,000 entries. */
  public void pruneIfOversized(Connection connection) throws SQLException {
    if (size > sizePruneThreshold) {
      prune(currentSnapshot(connection));
    }
  }

  /**
   * Maps every entry still holding its 32-bit id before the runtime acknowledges a position (see
   * the class Javadoc): against the latest snapshot if it is at most 10 s old, without a query;
   * else a new snapshot maps and prunes U.
   */
  public void mapBeforeAcknowledge(Connection connection) throws SQLException {
    if (firstUnmapped < 0) {
      return;
    }
    if (referenceSnapshot == null
        || nanoClock.getAsLong() - referenceAtNanos >= REFERENCE_MAX_AGE_NANOS) {
      prune(currentSnapshot(connection));
      return;
    }
    for (int index = firstUnmapped; index < size; index++) {
      if (!mapped[index]) {
        ids[index] = referenceSnapshot.toFullTransactionId(ids[index]);
        mapped[index] = true;
      }
    }
    firstUnmapped = -1;
  }

  /** Registers the check metrics; called once when a meter registry is present. */
  public void bindMetrics(MeterRegistry registry) {
    Objects.requireNonNull(registry, "registry");
    failedChecks =
        Counter.builder("dblog.runtime.source_visibility.check.failures.total")
            .tags("adapter", "postgres")
            .register(registry);
    checkDuration =
        Timer.builder("dblog.runtime.source_visibility.check.duration")
            .tags("adapter", "postgres")
            .register(registry);
    synchronized (UNCONFIRMED_GAUGES) {
      unconfirmedGauge =
          UNCONFIRMED_GAUGES.computeIfAbsent(
              registry,
              ignored -> {
                AtomicLong value = new AtomicLong();
                Gauge.builder(
                        "dblog.runtime.source_visibility.unconfirmed_transactions",
                        value,
                        AtomicLong::doubleValue)
                    .tags("adapter", "postgres")
                    .register(registry);
                return value;
              });
    }
    publishSize();
  }

  int consecutiveFailedChecks() {
    return consecutiveFailedChecks;
  }

  long checkLimitNanos() {
    return checkLimitNanos;
  }

  /** The tracked ids after the last prune (64-bit once mapped), for tests. */
  long[] trackedIds() {
    return Arrays.copyOf(ids, size);
  }

  /** The tables of the entry at the given position: {@code null} for every table, for tests. */
  @SuppressWarnings("unchecked")
  Set<TableId> trackedTables(int index) {
    Object value = tables[index];
    if (value == null) {
      return null;
    }
    return value instanceof TableId table ? Set.of(table) : Set.copyOf((Set<TableId>) value);
  }

  private long pollBudgetNanos() {
    int shift = Math.min(consecutiveFailedChecks, 30);
    long budget = INITIAL_POLL_BUDGET_NANOS << shift;
    return Math.min(checkLimitNanos, budget);
  }

  private void passed() {
    consecutiveFailedChecks = 0;
  }

  private SourceVisibilityPendingException failed(
      long now, boolean stuck, Collection<TableId> readTables) {
    if (consecutiveFailedChecks < Integer.MAX_VALUE) {
      consecutiveFailedChecks++;
    }
    if (failedChecks != null) {
      failedChecks.increment();
    }
    Map<String, Duration> pending = oldestPending(now, readTables);
    String reason =
        stuck
            ? "PostgreSQL transactions already processed from the log are not yet visible to new"
                + " snapshots, and one has been pending longer than the check limit of "
                + TimeUnit.NANOSECONDS.toMillis(checkLimitNanos)
                + " ms"
            : "PostgreSQL transactions already processed from the log did not become visible to"
                + " new snapshots within the check budget";
    SourceVisibilityPendingException failure =
        new SourceVisibilityPendingException(reason, pending, relevantCount(readTables));
    if (!failureLogged || now - failureLoggedAtNanos >= LOG_INTERVAL_NANOS) {
      failureLogged = true;
      failureLoggedAtNanos = now;
      log.warn(
          "dump or repair read deferred: {} (consecutive failed checks={})",
          failure.getMessage(),
          consecutiveFailedChecks);
    }
    return failure;
  }

  private Map<String, Duration> oldestPending(long now, Collection<TableId> readTables) {
    Integer[] order = new Integer[size];
    int count = 0;
    for (int index = 0; index < size; index++) {
      if (covers(tables[index], readTables)) {
        order[count++] = index;
      }
    }
    Integer[] relevant = Arrays.copyOf(order, count);
    Arrays.sort(relevant, (left, right) -> Long.compare(pendingSinceNanos[left], pendingSinceNanos[right]));
    Map<String, Duration> pending = new LinkedHashMap<>();
    for (int index = 0; index < relevant.length && pending.size() < MAX_PENDING_IN_EXCEPTION; index++) {
      int entry = relevant[index];
      pending.putIfAbsent(
          Long.toString(ids[entry]), Duration.ofNanos(Math.max(0L, now - pendingSinceNanos[entry])));
    }
    return pending;
  }

  private long oldestPendingAgeNanos(long now, Collection<TableId> readTables) {
    long oldest = 0L;
    for (int index = 0; index < size; index++) {
      if (covers(tables[index], readTables)) {
        oldest = Math.max(oldest, now - pendingSinceNanos[index]);
      }
    }
    return oldest;
  }

  private int relevantCount(Collection<TableId> readTables) {
    if (readTables == null) {
      return size;
    }
    int count = 0;
    for (int index = 0; index < size; index++) {
      if (covers(tables[index], readTables)) {
        count++;
      }
    }
    return count;
  }

  /** Whether an entry with the given tables can have changed a row of the read's tables. */
  @SuppressWarnings("unchecked")
  static boolean covers(Object entryTables, Collection<TableId> readTables) {
    if (readTables == null || entryTables == null) {
      return true;
    }
    if (entryTables instanceof TableId table) {
      return readTables.contains(table);
    }
    for (TableId table : (Set<TableId>) entryTables) {
      if (readTables.contains(table)) {
        return true;
      }
    }
    return false;
  }

  /** The stored form of an entry's tables: null for every table, one table, or a set. */
  private static Object tablesValue(Set<TableId> changedTables) {
    if (changedTables == null || changedTables.isEmpty()) {
      return null;
    }
    if (changedTables.size() == 1) {
      return changedTables.iterator().next();
    }
    return new HashSet<>(changedTables);
  }

  private PostgresSnapshot currentSnapshot(Connection connection) throws SQLException {
    return PostgresSnapshot.parse(probe.currentSnapshot(connection));
  }

  private void prune(PostgresSnapshot snapshot) {
    referenceSnapshot = snapshot;
    referenceAtNanos = nanoClock.getAsLong();
    int kept = 0;
    for (int index = 0; index < size; index++) {
      long id = mapped[index] ? ids[index] : snapshot.toFullTransactionId(ids[index]);
      if (snapshot.isFinished(id)) {
        continue;
      }
      ids[kept] = id;
      mapped[kept] = true;
      pendingSinceNanos[kept] = pendingSinceNanos[index];
      tables[kept] = tables[index];
      kept++;
    }
    Arrays.fill(tables, kept, size, null);
    size = kept;
    firstUnmapped = -1;
    sizePruneThreshold = Math.max(PRUNE_SIZE_THRESHOLD, size > Integer.MAX_VALUE / 2 ? size : size * 2);
    if (ids.length > 4 * INITIAL_CAPACITY && size < ids.length / 4) {
      resize(Math.max(INITIAL_CAPACITY, ids.length / 2));
    }
    publishSize();
  }

  private void add(long id, boolean isMapped, long pendingSince, Object entryTables) {
    if (size == ids.length) {
      resize(ids.length * 2);
    }
    ids[size] = id;
    mapped[size] = isMapped;
    pendingSinceNanos[size] = pendingSince;
    tables[size] = entryTables;
    if (!isMapped && firstUnmapped < 0) {
      firstUnmapped = size;
    }
    size++;
  }

  private void resize(int capacity) {
    ids = Arrays.copyOf(ids, capacity);
    mapped = Arrays.copyOf(mapped, capacity);
    pendingSinceNanos = Arrays.copyOf(pendingSinceNanos, capacity);
    tables = Arrays.copyOf(tables, capacity);
  }

  private void publishSize() {
    AtomicLong gauge = unconfirmedGauge;
    if (gauge != null) {
      gauge.set(size);
    }
  }

  /** Sleeps between polls; injectable for tests. */
  @FunctionalInterface
  interface Sleeper {
    void sleepNanos(long nanos) throws InterruptedException;

    static Sleeper threadSleep() {
      return nanos -> TimeUnit.NANOSECONDS.sleep(nanos);
    }
  }
}
