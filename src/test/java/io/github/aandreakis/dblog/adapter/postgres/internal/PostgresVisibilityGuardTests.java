package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.github.aandreakis.dblog.adapter.api.ProtocolDriftException;
import io.github.aandreakis.dblog.adapter.api.SourceVisibilityPendingException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.github.aandreakis.dblog.core.model.TableId;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.Set;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class PostgresVisibilityGuardTests {
  private static final TableId WIDGETS = new TableId("appdb", "public", "widgets");
  private static final TableId GADGETS = new TableId("appdb", "public", "gadgets");
  private static final TableId OTHER = new TableId("appdb", "public", "other");
  private static final long MS = TimeUnit.MILLISECONDS.toNanos(1);
  private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
  private static final String IDLE = "1000:1000:";

  private final Connection connection = Mockito.mock(Connection.class);
  private final FakePostgresVisibilityProbe probe = new FakePostgresVisibilityProbe();
  private final FakeClock clock = new FakeClock();
  private final PostgresVisibilityGuard guard =
      new PostgresVisibilityGuard(probe, Duration.ofSeconds(10), clock::now, clock::sleep);

  @Test
  void checkLimitIsHalfTheTimeoutMarginCappedAtTwentySecondsAndNeverNegative() {
    Duration status = Duration.ofSeconds(10);
    assertThat(PostgresVisibilityGuard.checkLimit(Duration.ofSeconds(60), status))
        .isEqualTo(Duration.ofSeconds(20));
    assertThat(PostgresVisibilityGuard.checkLimit(Duration.ofSeconds(30), status))
        .isEqualTo(Duration.ofSeconds(10));
    assertThat(PostgresVisibilityGuard.checkLimit(Duration.ofSeconds(11), status))
        .as("no floor: a short wal_sender_timeout gets a short limit")
        .isEqualTo(Duration.ofMillis(500));
    assertThat(PostgresVisibilityGuard.checkLimit(Duration.ofMillis(500), Duration.ofMillis(100)))
        .isEqualTo(Duration.ofMillis(200));
    assertThat(PostgresVisibilityGuard.checkLimit(Duration.ofSeconds(5), status))
        .as("status interval longer than the timeout: no polling")
        .isEqualTo(Duration.ZERO);
    assertThat(PostgresVisibilityGuard.checkLimit(Duration.ZERO, status))
        .as("wal_sender_timeout disabled")
        .isEqualTo(Duration.ofSeconds(20));
  }

  @Test
  void captureRunsOnceAndTracksTheRunningWritersThatAreNotFinished() throws Exception {
    probe.snapshots("990:1000:991,995");
    probe.writers.put(991L, Set.of(WIDGETS));
    probe.writers.put(995L, Set.of(WIDGETS));
    probe.writers.put(999L, Set.of(WIDGETS)); // below xmax and not running: finished

    guard.ensureCaptured(connection);
    guard.ensureCaptured(connection);

    assertThat(probe.calls).containsExactly("wal_sender_timeout", "snapshot", "writers");
    assertThat(guard.captured()).isTrue();
    assertThat(guard.trackedIds()).containsExactlyInAnyOrder(991, 995);
    // wal_sender_timeout 60 s, status interval 10 s: C = min(20 s, 25 s).
    assertThat(guard.checkLimitNanos()).isEqualTo(20 * SECOND);
  }

  @Test
  void captureFailureIsRetriedByTheNextGuardedRead() throws Exception {
    probe.snapshotFailure = new SQLTransientConnectionException("connection lost");

    assertThatThrownBy(() -> guard.ensureCaptured(connection)).isInstanceOf(SQLException.class);
    assertThat(guard.captured()).isFalse();
    assertThat(guard.hasUnconfirmed()).isFalse();

    probe.snapshotFailure = null;
    probe.snapshots("990:1000:991");
    probe.writers.put(991L, Set.of(WIDGETS));
    guard.ensureCaptured(connection);

    assertThat(guard.captured()).isTrue();
    assertThat(guard.trackedIds()).containsExactly(991);
    assertThat(probe.count("writers")).as("the failed attempt stopped at its snapshot").isEqualTo(1);
  }

  @Test
  void captureAlsoPrunesTransactionsProcessedBeforeIt() throws Exception {
    guard.recordProcessed(980);
    guard.recordProcessed(1002);
    probe.snapshots("990:1005:1002,1003");
    probe.writers.put(1002L, Set.of(WIDGETS));
    probe.writers.put(1003L, Set.of(WIDGETS));

    guard.ensureCaptured(connection);

    assertThat(guard.trackedIds()).containsExactlyInAnyOrder(1002, 1002, 1003);
  }

  @Test
  void emptySetPassesWithoutAnyQuery() throws Exception {
    captured();
    probe.calls.clear();

    guard.awaitVisible(connection, null);

    assertThat(probe.calls).isEmpty();
  }

  @Test
  void passesOnTheLowWatermarkSnapshotWithoutAStandaloneQuery() throws Exception {
    captured();
    guard.recordProcessed(1001);
    probe.calls.clear();

    guard.awaitVisible(connection, "1002:1002:");

    assertThat(probe.calls).isEmpty();
    assertThat(guard.hasUnconfirmed()).isFalse();
  }

  @Test
  void takesOneStandaloneSnapshotRightAwayWhenTheLowWatermarkSnapshotStillShowsAnEntry()
      throws Exception {
    captured();
    guard.recordProcessed(1001);
    probe.calls.clear();
    probe.snapshots("1002:1002:");

    guard.awaitVisible(connection, "1001:1002:1001");

    assertThat(probe.calls).containsExactly("snapshot");
    assertThat(clock.sleeps).isEmpty();
    assertThat(guard.hasUnconfirmed()).isFalse();
  }

  @Test
  void pollsWithDoublingIntervalsUntilTheSetIsEmpty() throws Exception {
    captured();
    guard.recordProcessed(1001);
    probe.snapshots("1001:1002:1001", "1001:1002:1001", "1001:1002:1001", "1001:1002:1001", "1002:1002:");

    guard.awaitVisible(connection, null);

    assertThat(probe.count("snapshot")).as("one right away, then four polls").isEqualTo(5);
    assertThat(clock.sleeps).containsExactly(1 * MS, 2 * MS, 4 * MS, 8 * MS);
    assertThat(guard.consecutiveFailedChecks()).isZero();
  }

  @Test
  void pollIntervalIsCappedAtFiftyMilliseconds() throws Exception {
    captured();
    guard.recordProcessed(1001);
    probe.idleSnapshot = "1001:1002:1001";

    assertThatThrownBy(() -> guard.awaitVisible(connection, null))
        .isInstanceOf(SourceVisibilityPendingException.class);

    assertThat(clock.sleeps).contains(32 * MS, 50 * MS).doesNotContain(64 * MS);
    assertThat(clock.sleeps.stream().mapToLong(Long::longValue).sum()).isEqualTo(SECOND);
  }

  @Test
  void consecutiveFailuresGrowTheBudgetAndPassResetsToOneSecond() throws Exception {
    probe.walSenderTimeout = Duration.ofSeconds(60); // C = 20 s
    captured();
    probe.idleSnapshot = "1001:1002:1001";

    guard.recordProcessed(1001);
    assertThat(failDuration()).isEqualTo(SECOND);
    assertThat(guard.consecutiveFailedChecks()).isEqualTo(1);
    assertThat(failDuration()).isEqualTo(2 * SECOND);
    assertThat(failDuration()).isEqualTo(4 * SECOND);
    assertThat(guard.consecutiveFailedChecks()).isEqualTo(3);

    // The entry clears: the check passes and the counter resets.
    probe.snapshots("1002:1002:");
    guard.awaitVisible(connection, null);
    assertThat(guard.consecutiveFailedChecks()).isZero();

    guard.recordProcessed(1003);
    probe.idleSnapshot = "1003:1004:1003";
    assertThat(failDuration()).isEqualTo(SECOND);
  }

  @Test
  void budgetIsCappedAtTheCheckLimit() throws Exception {
    probe.walSenderTimeout = Duration.ofSeconds(16); // C = 3 s
    captured();
    probe.idleSnapshot = "1001:1002:1001";
    guard.recordProcessed(1001);

    assertThat(failDuration()).isEqualTo(SECOND);
    assertThat(failDuration()).isEqualTo(2 * SECOND);
    // 4 s would exceed C = 3 s; the entry (pending exactly 3 s) is not yet older than C.
    assertThat(failDuration()).isEqualTo(3 * SECOND);
    // Now pending 6 s, longer than C: stuck, so the check fails at once.
    assertThat(failDuration()).isZero();
  }

  @Test
  void stuckEntryFailsAtOnceWithoutPolling() throws Exception {
    probe.walSenderTimeout = Duration.ofSeconds(14); // C = 2 s
    captured();
    probe.idleSnapshot = "1001:1002:1001";
    guard.recordProcessed(1001);
    clock.now += 2 * SECOND + 1;
    probe.calls.clear();

    SourceVisibilityPendingException failure =
        catchThrowableOfType(
            SourceVisibilityPendingException.class,
            () -> guard.awaitVisible(connection, "1001:1002:1001"));

    assertThat(probe.calls).as("one standalone snapshot after the low watermark's, no poll").containsExactly("snapshot");
    assertThat(clock.sleeps).isEmpty();
    assertThat(failure).hasMessageContaining("pending longer than the check limit");
    assertThat(failure.pendingTransactions()).containsOnlyKeys("1001");
    assertThat(failure.pendingTransactions().get("1001")).isEqualTo(Duration.ofNanos(2 * SECOND + 1));
  }

  @Test
  void stuckCaptureEntryFailsEveryCheckAtOnceUntilItEnds() throws Exception {
    probe.walSenderTimeout = Duration.ofSeconds(14); // C = 2 s
    probe.snapshots("990:1000:995");
    probe.writers.put(995L, Set.of(WIDGETS));
    guard.ensureCaptured(connection);
    probe.idleSnapshot = "990:1000:995";
    clock.now += 3 * SECOND;

    for (int attempt = 0; attempt < 3; attempt++) {
      probe.calls.clear();
      assertThatThrownBy(() -> guard.awaitVisible(connection, null))
          .isInstanceOf(SourceVisibilityPendingException.class);
      assertThat(probe.calls).containsExactly("snapshot");
    }

    probe.idleSnapshot = "1000:1000:";
    guard.awaitVisible(connection, null);
    assertThat(guard.hasUnconfirmed()).isFalse();
  }

  @Test
  void entriesAreMappedToSixtyFourBitsAtTheFirstSnapshotAndComparedExactlyAfterwards()
      throws Exception {
    long epoch = 1L << 32;
    long xmax = 7 * epoch + 3; // just past an epoch boundary
    probe.snapshots((xmax - 1) + ":" + xmax + ":");
    guard.ensureCaptured(connection);

    long processed32 = epoch - 2; // full id 7 * 2^32 - 2, from the previous epoch
    guard.recordProcessed(processed32);
    probe.idleSnapshot = (xmax - 10) + ":" + xmax + ":" + (7 * epoch - 2);
    assertThatThrownBy(() -> guard.awaitVisible(connection, (xmax - 10) + ":" + xmax + ":" + (7 * epoch - 2)))
        .isInstanceOfAny(SourceVisibilityPendingException.class);
    assertThat(guard.trackedIds()).containsExactly(7 * epoch - 2);

    // Much later the 64-bit id is still compared exactly (the 32-bit id would now map elsewhere).
    long later = 8 * epoch + (epoch - 100);
    guard.awaitVisible(connection, (later - 5) + ":" + later + ":");
    assertThat(guard.hasUnconfirmed()).isFalse();
  }

  @Test
  void idsAtOrAboveXmaxAreNotYetVisible() throws Exception {
    captured();
    guard.recordProcessed(1000);
    guard.recordProcessed(1005);
    probe.idleSnapshot = "1000:1000:";

    assertThatThrownBy(() -> guard.awaitVisible(connection, "1000:1000:"))
        .isInstanceOf(SourceVisibilityPendingException.class);
    assertThat(guard.trackedIds()).containsExactly(1000, 1005);
  }

  @Test
  void malformedSnapshotFailsClosedAsProtocolDrift() throws Exception {
    captured();
    guard.recordProcessed(1001);

    assertThatThrownBy(() -> guard.awaitVisible(connection, "not-a-snapshot"))
        .isInstanceOf(ProtocolDriftException.class);
    probe.snapshots("1002:1001:");
    assertThatThrownBy(() -> guard.awaitVisible(connection, null))
        .isInstanceOf(ProtocolDriftException.class);
  }

  @Test
  void snapshotQueryFailurePropagatesAsTheSqlFailure() throws Exception {
    captured();
    guard.recordProcessed(1001);
    probe.snapshotFailure = new SQLTransientConnectionException("connection lost");

    assertThatThrownBy(() -> guard.awaitVisible(connection, "1001:1002:1001"))
        .isInstanceOf(SQLTransientConnectionException.class);
    assertThatThrownBy(() -> guard.pruneIfUnconfirmed(connection))
        .isInstanceOf(SQLTransientConnectionException.class);
  }

  @Test
  void pruneAfterHeartbeatQueriesOnlyWhenTheSetIsNotEmpty() throws Exception {
    guard.pruneIfUnconfirmed(connection);
    assertThat(probe.calls).isEmpty();

    guard.recordProcessed(1001);
    probe.snapshots("1002:1002:");
    guard.pruneIfUnconfirmed(connection);

    assertThat(probe.calls).containsExactly("snapshot");
    assertThat(guard.hasUnconfirmed()).isFalse();
  }

  @Test
  void sizeTriggeredPruneRunsOnlyAboveOneHundredThousandEntries() throws Exception {
    for (int index = 0; index < PostgresVisibilityGuard.PRUNE_SIZE_THRESHOLD; index++) {
      guard.recordProcessed(1000 + index);
    }
    guard.pruneIfOversized(connection);
    assertThat(probe.calls).isEmpty();

    guard.recordProcessed(1000 + PostgresVisibilityGuard.PRUNE_SIZE_THRESHOLD);
    long xmax = 1001L + PostgresVisibilityGuard.PRUNE_SIZE_THRESHOLD;
    probe.snapshots(xmax + ":" + xmax + ":");
    guard.pruneIfOversized(connection);

    assertThat(probe.calls).containsExactly("snapshot");
    assertThat(guard.unconfirmedCount()).isZero();
  }

  @Test
  void beforeAnAcknowledgementEntriesAreMappedAgainstARecentSnapshotWithoutAQuery() throws Exception {
    long epoch1 = 1L << 32;
    probe.snapshots((epoch1 + 5) + ":" + (epoch1 + 10) + ":");
    guard.ensureCaptured(connection);
    probe.calls.clear();
    guard.recordProcessed(0xFFFF_FFF0L); // previous epoch
    guard.recordProcessed(7); // this epoch

    clock.now += 9 * SECOND;
    guard.mapBeforeAcknowledge(connection);

    assertThat(probe.calls).as("the capture snapshot is 9 s old: no query").isEmpty();
    assertThat(guard.trackedIds()).containsExactly(epoch1 - 16, epoch1 + 7);
  }

  @Test
  void beforeAnAcknowledgementAStaleReferenceTakesANewSnapshot() throws Exception {
    probe.snapshots("1000:1000:");
    guard.ensureCaptured(connection);
    probe.calls.clear();
    guard.recordProcessed(1001);
    guard.recordProcessed(1002);

    clock.now += 10 * SECOND;
    probe.snapshots("1002:1003:1002");
    guard.mapBeforeAcknowledge(connection);

    assertThat(probe.calls).containsExactly("snapshot");
    assertThat(guard.trackedIds()).as("mapped and pruned").containsExactly(1002L);

    // Everything is mapped now: the next acknowledgement does nothing, however late.
    clock.now += 3600 * SECOND;
    guard.mapBeforeAcknowledge(connection);
    assertThat(probe.calls).containsExactly("snapshot");
  }

  @Test
  void beforeAnAcknowledgementWithoutAnySnapshotYetANewOneIsTaken() throws Exception {
    guard.recordProcessed(41);
    probe.snapshots("40:42:41");

    guard.mapBeforeAcknowledge(connection);

    assertThat(probe.calls).containsExactly("snapshot");
    assertThat(guard.trackedIds()).containsExactly(41L);
  }

  @Test
  void failureCarriesPendingIdsAndAgesOldestFirst() throws Exception {
    captured();
    guard.recordProcessed(1003);
    clock.now += 5 * MS;
    guard.recordProcessed(1001);
    probe.idleSnapshot = "1001:1004:1001,1003";

    SourceVisibilityPendingException failure =
        catchThrowableOfType(
            SourceVisibilityPendingException.class, () -> guard.awaitVisible(connection, null));

    assertThat(failure.pendingTransactions().keySet()).containsExactly("1003", "1001");
    assertThat(failure).hasMessageContaining("pending transactions=2").hasMessageContaining("1003");
  }

  @Test
  void metricsCountFailuresTimeChecksAndGaugeTheSetSize() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    guard.bindMetrics(registry);
    captured();
    guard.recordProcessed(1001);
    guard.recordProcessed(1002);

    assertThat(registry.get("dblog.runtime.source_visibility.unconfirmed_transactions").gauge().value())
        .isEqualTo(2.0d);

    probe.idleSnapshot = "1001:1003:1001,1002";
    assertThatThrownBy(() -> guard.awaitVisible(connection, null))
        .isInstanceOf(SourceVisibilityPendingException.class);
    probe.idleSnapshot = "1003:1003:";
    guard.awaitVisible(connection, null);

    assertThat(registry.get("dblog.runtime.source_visibility.check.failures.total").counter().count())
        .isEqualTo(1.0d);
    assertThat(registry.get("dblog.runtime.source_visibility.check.duration").timer().count())
        .isEqualTo(2L);
    assertThat(
            registry
                .get("dblog.runtime.source_visibility.check.duration")
                .timer()
                .totalTime(TimeUnit.NANOSECONDS))
        .isEqualTo((double) SECOND);
    assertThat(registry.get("dblog.runtime.source_visibility.unconfirmed_transactions").gauge().value())
        .isZero();
  }

  @Test
  void interruptedPollStopsTheCheckAsAnInterruptAndKeepsTheFlag() throws Exception {
    PostgresVisibilityGuard interrupting =
        new PostgresVisibilityGuard(
            probe,
            Duration.ofSeconds(10),
            clock::now,
            nanos -> {
              throw new InterruptedException("stop");
            });
    probe.snapshots("990:1000:");
    interrupting.ensureCaptured(connection);
    interrupting.recordProcessed(1001);
    probe.idleSnapshot = "1001:1002:1001";

    try {
      assertThatThrownBy(() -> interrupting.awaitVisible(connection, null))
          .as("an interrupt asks the loop to stop; it is not a visibility failure")
          .isInstanceOf(IllegalStateException.class)
          .hasCauseInstanceOf(InterruptedException.class);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(interrupting.consecutiveFailedChecks()).isZero();
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void aReadWaitsOnlyForTransactionsThatChangedItsTable() throws Exception {
    captured();
    guard.recordProcessed(1001, Set.of(WIDGETS));
    guard.recordProcessed(1002, Set.of(GADGETS));
    probe.idleSnapshot = "1000:1003:1001,1002";

    assertThat(guard.hasUnconfirmed(Set.of(WIDGETS))).isTrue();
    assertThat(guard.hasUnconfirmed(Set.of(OTHER))).isFalse();
    SourceVisibilityPendingException failure =
        catchThrowableOfType(
            SourceVisibilityPendingException.class,
            () -> guard.awaitVisible(connection, null, Set.of(WIDGETS)));
    assertThat(failure.pendingTransactions()).as("only the transaction on widgets").containsOnlyKeys("1001");

    probe.calls.clear();
    guard.awaitVisible(connection, null, Set.of(OTHER));
    assertThat(probe.calls).as("nothing to wait for: no query").isEmpty();

    probe.idleSnapshot = "1002:1003:1002";
    guard.awaitVisible(connection, null, Set.of(WIDGETS));
    assertThatThrownBy(() -> guard.awaitVisible(connection, null, Set.of(GADGETS)))
        .isInstanceOf(SourceVisibilityPendingException.class);
    assertThat(guard.trackedIds()).containsExactly(1002);
  }

  @Test
  void aTransactionThatChangedSeveralTablesCountsForEachOfThem() throws Exception {
    captured();
    guard.recordProcessed(1001, Set.of(WIDGETS, GADGETS));
    probe.idleSnapshot = "1000:1002:1001";

    assertThat(guard.trackedTables(0)).containsExactlyInAnyOrder(WIDGETS, GADGETS);
    assertThatThrownBy(() -> guard.awaitVisible(connection, null, Set.of(GADGETS)))
        .isInstanceOf(SourceVisibilityPendingException.class);
    guard.awaitVisible(connection, null, Set.of(OTHER));
  }

  @Test
  void aTransactionRecordedWithoutTablesCountsForEveryTable() throws Exception {
    captured();
    guard.recordProcessed(1001);
    probe.idleSnapshot = "1000:1002:1001";

    assertThat(guard.trackedTables(0)).isNull();
    assertThatThrownBy(() -> guard.awaitVisible(connection, null, Set.of(OTHER)))
        .isInstanceOf(SourceVisibilityPendingException.class);
  }

  @Test
  void theCaptureTracksEveryRunningWriterWithItsTables() throws Exception {
    probe.snapshots("990:1000:991,995");
    probe.writers.put(991L, Set.of(WIDGETS, OTHER));
    probe.writers.put(995L, Set.of(OTHER));
    guard.ensureCaptured(connection);
    probe.idleSnapshot = "990:1000:991,995";

    assertThat(guard.trackedIds()).containsExactlyInAnyOrder(991, 995);
    guard.awaitVisible(connection, null, Set.of(GADGETS));
    SourceVisibilityPendingException failure =
        catchThrowableOfType(
            SourceVisibilityPendingException.class,
            () -> guard.awaitVisible(connection, null, Set.of(WIDGETS)));
    assertThat(failure.pendingTransactions()).containsOnlyKeys("991");
  }

  @Test
  void theStuckRuleCountsOnlyTransactionsOfTheReadsTables() throws Exception {
    probe.walSenderTimeout = Duration.ofSeconds(14); // C = 2 s
    captured();
    guard.recordProcessed(1001, Set.of(GADGETS));
    clock.now += 3 * SECOND;
    guard.recordProcessed(1002, Set.of(WIDGETS));
    probe.snapshots("1000:1003:1001,1002");
    probe.idleSnapshot = "1000:1003:1001";

    guard.awaitVisible(connection, null, Set.of(WIDGETS));

    assertThat(guard.trackedIds()).as("1001 on gadgets is old but irrelevant here").containsExactly(1001);
  }

  private void captured() throws SQLException {
    probe.snapshots(IDLE);
    guard.ensureCaptured(connection);
    probe.calls.clear();
  }

  private long failDuration() {
    long before = clock.now;
    assertThatThrownBy(() -> guard.awaitVisible(connection, null))
        .isInstanceOf(SourceVisibilityPendingException.class);
    return clock.now - before;
  }

  /** Monotonic fake clock; sleeping advances it. */
  private static final class FakeClock {
    private long now = 1_000 * SECOND;
    private final List<Long> sleeps = new ArrayList<>();

    long now() {
      return now;
    }

    void sleep(long nanos) {
      sleeps.add(nanos);
      now += nanos;
    }
  }
}
