package io.github.aandreakis.dblog.controlplane.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class AsyncControlPlaneEventStoreTests {
  @Test
  void flushesPendingWritesBeforeServingReads() throws Exception {
    try (AsyncControlPlaneEventStore store =
        new AsyncControlPlaneEventStore(new InMemoryControlPlaneEventStore(10))) {
      store.record("stage-a", List.of(event(1)));

      assertThat(store.cumulativeEventsObserved()).isEqualTo(1L);
      assertThat(store.recentEventWindowSize()).isEqualTo(1);
      assertThat(store.recentEvents(10)).hasSize(1);
    }
  }

  @Test
  void recordReturnsWithoutBlockingOnSlowDelegate() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ControlPlaneEventStore slowDelegate =
        new ControlPlaneEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            started.countDown();
            try {
              release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
            }
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return List.of();
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return List.of();
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return List.of();
          }

          @Override
          public int recentEventWindowSize() {
            return 0;
          }

          @Override
          public long cumulativeEventsObserved() {
            return 0L;
          }
        };
    try (AsyncControlPlaneEventStore store = new AsyncControlPlaneEventStore(slowDelegate)) {
      assertTimeoutPreemptively(
          Duration.ofMillis(250), () -> store.record("stage-a", List.of(event(1))));
      assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
      release.countDown();
    }
  }

  @Test
  void readsFallBackCleanlyToConsistentSnapshotWhenWriterBacklogExceedsBudget() throws Exception {
    InMemoryControlPlaneEventStore backing = new InMemoryControlPlaneEventStore(16);
    CountDownLatch secondBatchStarted = new CountDownLatch(1);
    CountDownLatch releaseSecondBatch = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger recordCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    ControlPlaneEventStore gatedDelegate =
        new ControlPlaneEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            if (recordCalls.incrementAndGet() == 2) {
              secondBatchStarted.countDown();
              try {
                releaseSecondBatch.await(10, TimeUnit.SECONDS);
              } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
              }
            }
            backing.record(stageLabel, events);
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return backing.recentEvents(limit);
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return backing.recentEventsForTable(tableDisplayName, limit);
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return backing.tableSummaries();
          }

          @Override
          public int recentEventWindowSize() {
            return backing.recentEventWindowSize();
          }

          @Override
          public long cumulativeEventsObserved() {
            return backing.cumulativeEventsObserved();
          }
        };

    try (AsyncControlPlaneEventStore store = new AsyncControlPlaneEventStore(gatedDelegate)) {
      store.record("stage-1", List.of(event(1)));
      assertThat(store.cumulativeEventsObserved()).isEqualTo(1L);

      // Block writer on batch 2 so the queue is not idle.
      store.record("stage-2", List.of(event(2)));
      assertThat(secondBatchStarted.await(2, TimeUnit.SECONDS)).isTrue();

      // Reads must return the consistent in-memory snapshot within a short budget rather than
      // blocking 5 seconds and throwing IllegalStateException.
      List<ControlPlaneEventStore.RecordedEvent> snapshot =
          assertTimeoutPreemptively(Duration.ofSeconds(1), () -> store.recentEvents(10));
      assertThat(snapshot).hasSize(1);
      assertThat(
              assertTimeoutPreemptively(
                  Duration.ofSeconds(1), store::cumulativeEventsObserved))
          .isEqualTo(1L);
      assertThat(
              assertTimeoutPreemptively(
                  Duration.ofSeconds(1), store::recentEventWindowSize))
          .isEqualTo(1);
      assertThat(
              assertTimeoutPreemptively(Duration.ofSeconds(1), store::tableSummaries))
          .hasSize(1);
      assertThat(
              assertTimeoutPreemptively(
                  Duration.ofSeconds(1),
                  () -> store.recentEventsForTable("source.appdb.widgets", 10)))
          .hasSize(1);

      releaseSecondBatch.countDown();
      assertThat(store.cumulativeEventsObserved()).isEqualTo(2L);
      assertThat(store.recentEvents(10)).hasSize(2);
    } finally {
      releaseSecondBatch.countDown();
    }
  }

  @Test
  void defaultQueueIsBoundedAndDropsOldestPendingBatchesUnderBurst() throws Exception {
    CountDownLatch firstStarted = new CountDownLatch(1);
    CountDownLatch releaseFirst = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger recordedBatches =
        new java.util.concurrent.atomic.AtomicInteger();
    ControlPlaneEventStore slowDelegate =
        new ControlPlaneEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            if (recordedBatches.incrementAndGet() == 1) {
              firstStarted.countDown();
              try {
                releaseFirst.await(10, TimeUnit.SECONDS);
              } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
              }
            }
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return List.of();
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return List.of();
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return List.of();
          }

          @Override
          public int recentEventWindowSize() {
            return 0;
          }

          @Override
          public long cumulativeEventsObserved() {
            return 0L;
          }
        };

    try (AsyncControlPlaneEventStore store = new AsyncControlPlaneEventStore(slowDelegate)) {
      store.record("stage-0", List.of(event(0)));
      assertThat(firstStarted.await(2, TimeUnit.SECONDS)).isTrue();
      for (int i = 1; i <= 3000; i++) {
        store.record("stage-" + i, List.of(event(i)));
      }
      releaseFirst.countDown();
      store.recentEvents(1);
      // Bounded queue must have dropped oldest queued updates rather than buffering all 3000.
      assertThat(store.queueCapacity()).isEqualTo(AsyncControlPlaneEventStore.DEFAULT_QUEUE_CAPACITY);
      assertThat(store.droppedBatchCount()).isPositive();
      assertThat(store.droppedEventCount()).isEqualTo(store.droppedBatchCount());
      assertThat(recordedBatches.get()).isLessThan(3001);
    } finally {
      releaseFirst.countDown();
    }
  }

  @Test
  void boundedQueueEvictsOldestAndRetainsNewestBatchesWithExactDropCounters() throws Exception {
    InMemoryControlPlaneEventStore backing = new InMemoryControlPlaneEventStore(16);
    CountDownLatch firstStarted = new CountDownLatch(1);
    CountDownLatch releaseFirst = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger calls =
        new java.util.concurrent.atomic.AtomicInteger();
    ControlPlaneEventStore gatedDelegate =
        new ControlPlaneEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            if (calls.incrementAndGet() == 1) {
              firstStarted.countDown();
              try {
                releaseFirst.await(5, TimeUnit.SECONDS);
              } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
              }
            }
            backing.record(stageLabel, events);
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return backing.recentEvents(limit);
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return backing.recentEventsForTable(tableDisplayName, limit);
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return backing.tableSummaries();
          }

          @Override
          public int recentEventWindowSize() {
            return backing.recentEventWindowSize();
          }

          @Override
          public long cumulativeEventsObserved() {
            return backing.cumulativeEventsObserved();
          }
        };

    try (AsyncControlPlaneEventStore store =
        new AsyncControlPlaneEventStore(gatedDelegate, 3, Duration.ofMillis(100))) {
      store.record("stage-1", List.of(event(1)));
      assertThat(firstStarted.await(2, TimeUnit.SECONDS)).isTrue();

      // Queue capacity is 3; enqueueing 5 more batches (2 events each) must drop stage-2 & stage-3.
      store.record("stage-2", List.of(event(20), event(21)));
      store.record("stage-3", List.of(event(30), event(31)));
      store.record("stage-4", List.of(event(40), event(41)));
      store.record("stage-5", List.of(event(50), event(51)));
      store.record("stage-6", List.of(event(60), event(61)));

      assertThat(store.droppedBatchCount()).isEqualTo(2L);
      assertThat(store.droppedEventCount()).isEqualTo(4L);

      releaseFirst.countDown();
      List<ControlPlaneEventStore.RecordedEvent> recorded = store.recentEvents(20);
      assertThat(recorded)
          .extracting(ControlPlaneEventStore.RecordedEvent::stageLabel)
          .containsExactly(
              "stage-1", "stage-4", "stage-4", "stage-5", "stage-5", "stage-6", "stage-6");
    } finally {
      releaseFirst.countDown();
    }
  }

  @Test
  void workerSurvivesDelegateFailureAndValidatesArguments() throws Exception {
    InMemoryControlPlaneEventStore backing = new InMemoryControlPlaneEventStore(10);
    assertThatThrownBy(() -> new AsyncControlPlaneEventStore(backing, 0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> new AsyncControlPlaneEventStore(backing, 4, Duration.ofMillis(-1)))
        .isInstanceOf(IllegalArgumentException.class);

    java.util.concurrent.atomic.AtomicInteger calls =
        new java.util.concurrent.atomic.AtomicInteger();
    ControlPlaneEventStore flakyDelegate =
        new ControlPlaneEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            if (calls.incrementAndGet() == 1) {
              throw new IllegalStateException("simulated delegate error");
            }
            backing.record(stageLabel, events);
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return backing.recentEvents(limit);
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return backing.recentEventsForTable(tableDisplayName, limit);
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return backing.tableSummaries();
          }

          @Override
          public int recentEventWindowSize() {
            return backing.recentEventWindowSize();
          }

          @Override
          public long cumulativeEventsObserved() {
            return backing.cumulativeEventsObserved();
          }
        };

    try (AsyncControlPlaneEventStore store =
        new AsyncControlPlaneEventStore(flakyDelegate, 4, Duration.ofMillis(200))) {
      store.record("failing-stage", List.of(event(1)));
      store.record("healthy-stage", List.of(event(2)));
      assertThat(store.cumulativeEventsObserved()).isEqualTo(1L);
      assertThat(store.recentEvents(10))
          .extracting(ControlPlaneEventStore.RecordedEvent::stageLabel)
          .containsExactly("healthy-stage");
    }
  }

  @Test
  void callerInterruptedCloseAbortsPendingBatchesAwaitsWorkerExitAndPreservesInterruptFlag()
      throws Exception {
    CountDownLatch firstStarted = new CountDownLatch(1);
    CountDownLatch workerExitedDelegate = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean delegateClosed =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicBoolean workerAliveAtDelegateClose =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicInteger postCloseRecords =
        new java.util.concurrent.atomic.AtomicInteger();
    java.util.concurrent.atomic.AtomicInteger totalRecords =
        new java.util.concurrent.atomic.AtomicInteger();

    interface CloseableEventStore extends ControlPlaneEventStore, AutoCloseable {}
    CloseableEventStore delegate =
        new CloseableEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            if (delegateClosed.get()) {
              postCloseRecords.incrementAndGet();
            }
            int call = totalRecords.incrementAndGet();
            if (call == 1) {
              firstStarted.countDown();
              try {
                Thread.sleep(10_000L);
              } catch (InterruptedException ex) {
                // Simulate cleanup work (~50ms) before returning after interrupt.
                long until = System.nanoTime() + Duration.ofMillis(50).toNanos();
                while (System.nanoTime() < until) {
                  Thread.onSpinWait();
                }
                Thread.currentThread().interrupt();
              } finally {
                workerExitedDelegate.countDown();
              }
            }
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return List.of();
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return List.of();
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return List.of();
          }

          @Override
          public int recentEventWindowSize() {
            return 0;
          }

          @Override
          public long cumulativeEventsObserved() {
            return 0L;
          }

          @Override
          public void close() {
            workerAliveAtDelegateClose.set(workerExitedDelegate.getCount() > 0);
            delegateClosed.set(true);
          }
        };

    AsyncControlPlaneEventStore store =
        new AsyncControlPlaneEventStore(delegate, 32, Duration.ofMillis(50));
    store.record("stage-1", List.of(event(1)));
    assertThat(firstStarted.await(2, TimeUnit.SECONDS)).isTrue();
    for (int i = 2; i <= 11; i++) {
      store.record("stage-" + i, List.of(event(i)));
    }

    Thread.currentThread().interrupt();
    try {
      store.close();
      assertThat(Thread.currentThread().isInterrupted())
          .as("close() must preserve caller interrupt flag")
          .isTrue();
    } finally {
      Thread.interrupted();
    }

    // Give any leaked worker a brief window to misbehave if it did not stop.
    Thread.sleep(100L);
    assertThat(workerAliveAtDelegateClose.get())
        .as("close() must wait for interrupted worker exit before closing delegate")
        .isFalse();
    assertThat(postCloseRecords.get())
        .as("worker must never invoke delegate.record() after delegate.close()")
        .isZero();
    assertThat(totalRecords.get())
        .as("aborted close must not drain remaining queued batches after force-stop")
        .isEqualTo(1);
    assertThat(store.droppedBatchCount()).isEqualTo(10L);
    assertThat(store.droppedEventCount()).isEqualTo(10L);
  }

  @Test
  void interruptedReaderReturnsConsistentSnapshotWithoutThrowingAndPreservesInterruptFlag()
      throws Exception {
    InMemoryControlPlaneEventStore backing = new InMemoryControlPlaneEventStore(16);
    CountDownLatch secondStarted = new CountDownLatch(1);
    CountDownLatch releaseSecond = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger calls =
        new java.util.concurrent.atomic.AtomicInteger();
    ControlPlaneEventStore gatedDelegate =
        new ControlPlaneEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            if (calls.incrementAndGet() == 2) {
              secondStarted.countDown();
              try {
                releaseSecond.await(5, TimeUnit.SECONDS);
              } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
              }
            }
            backing.record(stageLabel, events);
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return backing.recentEvents(limit);
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return backing.recentEventsForTable(tableDisplayName, limit);
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return backing.tableSummaries();
          }

          @Override
          public int recentEventWindowSize() {
            return backing.recentEventWindowSize();
          }

          @Override
          public long cumulativeEventsObserved() {
            return backing.cumulativeEventsObserved();
          }
        };

    try (AsyncControlPlaneEventStore store =
        new AsyncControlPlaneEventStore(gatedDelegate, 8, Duration.ofSeconds(2))) {
      store.record("stage-1", List.of(event(1)));
      assertThat(store.cumulativeEventsObserved()).isEqualTo(1L);

      store.record("stage-2", List.of(event(2)));
      assertThat(secondStarted.await(2, TimeUnit.SECONDS)).isTrue();

      Thread.currentThread().interrupt();
      try {
        long startNanos = System.nanoTime();
        List<ControlPlaneEventStore.RecordedEvent> snapshot = store.recentEvents(10);
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertThat(elapsedMillis).isLessThan(500L);
        assertThat(snapshot).hasSize(1);
        assertThat(Thread.currentThread().isInterrupted())
            .as("interrupted reader must preserve interrupt flag")
            .isTrue();
      } finally {
        Thread.interrupted();
      }
      releaseSecond.countDown();
    } finally {
      releaseSecond.countDown();
    }
  }

  @Test
  void timedOutCloseAbortsRemainingQueuedBatchesAndNeverRecordsAfterDelegateClose()
      throws Exception {
    CountDownLatch firstStarted = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean delegateClosed =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicInteger postCloseRecords =
        new java.util.concurrent.atomic.AtomicInteger();
    java.util.concurrent.atomic.AtomicInteger totalRecords =
        new java.util.concurrent.atomic.AtomicInteger();

    interface CloseableEventStore extends ControlPlaneEventStore, AutoCloseable {}
    CloseableEventStore delegate =
        new CloseableEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            if (delegateClosed.get()) {
              postCloseRecords.incrementAndGet();
            }
            if (totalRecords.incrementAndGet() == 1) {
              firstStarted.countDown();
              try {
                Thread.sleep(10_000L);
              } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
              }
            }
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return List.of();
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return List.of();
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return List.of();
          }

          @Override
          public int recentEventWindowSize() {
            return 0;
          }

          @Override
          public long cumulativeEventsObserved() {
            return 0L;
          }

          @Override
          public void close() {
            delegateClosed.set(true);
          }
        };

    AsyncControlPlaneEventStore store =
        new AsyncControlPlaneEventStore(
            delegate, 32, Duration.ofMillis(50), Duration.ofMillis(40));
    store.record("stage-1", List.of(event(1)));
    assertThat(firstStarted.await(2, TimeUnit.SECONDS)).isTrue();
    for (int i = 2; i <= 14; i++) {
      store.record("stage-" + i, List.of(event(i)));
    }

    store.close();
    Thread.sleep(100L);

    assertThat(delegateClosed.get()).isTrue();
    assertThat(postCloseRecords.get())
        .as("worker must never invoke delegate.record() after delegate.close()")
        .isZero();
    assertThat(totalRecords.get())
        .as("timed-out close must abort queued batches rather than continuing after close")
        .isEqualTo(1);
    assertThat(store.droppedBatchCount()).isEqualTo(13L);
    assertThat(store.droppedEventCount()).isEqualTo(13L);
  }

  @Test
  void recordStopsRetainingBatchesAfterAbnormalWorkerExit() throws Exception {
    CountDownLatch errorThrown = new CountDownLatch(1);
    ControlPlaneEventStore fatalDelegate =
        new ControlPlaneEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            errorThrown.countDown();
            throw new AssertionError("simulated fatal worker error");
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return List.of();
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return List.of();
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return List.of();
          }

          @Override
          public int recentEventWindowSize() {
            return 0;
          }

          @Override
          public long cumulativeEventsObserved() {
            return 0L;
          }
        };

    try (AsyncControlPlaneEventStore store =
        new AsyncControlPlaneEventStore(fatalDelegate, 8, Duration.ofMillis(50))) {
      store.record("fatal", List.of(event(1)));
      assertThat(errorThrown.await(2, TimeUnit.SECONDS)).isTrue();
      // Wait for workerStopped to flip cleanly.
      assertThat(store.recentEvents(10)).isEmpty();

      for (int i = 2; i <= 10; i++) {
        store.record("after-death-" + i, List.of(event(i)));
      }
      assertThat(store.pendingBatchCount())
          .as("record() must not retain queued batches after the worker thread stops")
          .isZero();
    }
  }

  @Test
  void closeTransfersDelegateCloseToWorkerWhenRecordStaysBlockedPastForceJoinTimeout()
      throws Exception {
    CountDownLatch recordStarted = new CountDownLatch(1);
    CountDownLatch releaseRecord = new CountDownLatch(1);
    CountDownLatch delegateClosedLatch = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean inRecord =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicBoolean closedWhileInRecord =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    java.util.concurrent.atomic.AtomicInteger closeCount =
        new java.util.concurrent.atomic.AtomicInteger();

    interface CloseableEventStore extends ControlPlaneEventStore, AutoCloseable {}
    CloseableEventStore blockingDelegate =
        new CloseableEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {
            inRecord.set(true);
            recordStarted.countDown();
            try {
              // Ignore interruption to simulate an uninterruptible write lasting beyond join timeout.
              while (true) {
                try {
                  if (releaseRecord.await(5, TimeUnit.SECONDS)) {
                    break;
                  }
                } catch (InterruptedException ignored) {
                  // keep waiting until test releases record
                }
              }
            } finally {
              inRecord.set(false);
            }
          }

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return List.of();
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            return List.of();
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return List.of();
          }

          @Override
          public int recentEventWindowSize() {
            return 0;
          }

          @Override
          public long cumulativeEventsObserved() {
            return 0L;
          }

          @Override
          public void close() {
            if (inRecord.get()) {
              closedWhileInRecord.set(true);
            }
            closeCount.incrementAndGet();
            delegateClosedLatch.countDown();
          }
        };

    AsyncControlPlaneEventStore store =
        new AsyncControlPlaneEventStore(
            blockingDelegate, 8, Duration.ofMillis(50), Duration.ofMillis(20));
    try {
      store.record("stuck-stage", List.of(event(1)));
      assertThat(recordStarted.await(2, TimeUnit.SECONDS)).isTrue();

      store.close();

      assertThat(closeCount.get())
          .as("close() must not close delegate while worker is still inside delegate.record()")
          .isZero();
      assertThat(closedWhileInRecord.get()).isFalse();

      releaseRecord.countDown();
      assertThat(delegateClosedLatch.await(2, TimeUnit.SECONDS))
          .as("worker finally block must close delegate once in-flight record() completes")
          .isTrue();
      assertThat(closedWhileInRecord.get()).isFalse();
      assertThat(closeCount.get()).isEqualTo(1);
    } finally {
      releaseRecord.countDown();
    }
  }

  private static ChangeEvent event(int id) {
    return ChangeEventTestFixtures.fromRowMaps(
        new TableId("source", "appdb", "widgets"),
        OperationType.UPDATE,
        CaptureOrigin.LOG,
        Map.of("id", id),
        null,
        Map.of("id", id),
        new OpaqueSourcePosition("source:" + id),
        "tx-" + id,
        null);
  }
}
