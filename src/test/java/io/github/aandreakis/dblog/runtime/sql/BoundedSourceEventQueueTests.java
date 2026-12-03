package io.github.aandreakis.dblog.runtime.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

class BoundedSourceEventQueueTests {
  @Test
  void tracksQueueDepthAndSnapshotAccounting() {
    BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("mysql", 4);

    assertThat(queue.enqueue("a")).isTrue();
    assertThat(queue.enqueue("b")).isTrue();
    assertThat(queue.depth()).isEqualTo(2);

    SourceFlowControlSnapshot snapshot = queue.snapshot();
    assertThat(snapshot.mode()).isEqualTo(SourceFlowControlSnapshot.Mode.BOUNDED_QUEUE);
    assertThat(snapshot.queueCapacity()).isEqualTo(4);
    assertThat(snapshot.queueDepth()).isEqualTo(2);
    assertThat(snapshot.totalEnqueued()).isEqualTo(2L);

    assertThat(queue.pollNow()).contains("a");
    assertThat(queue.depth()).isEqualTo(1);
    assertThat(queue.snapshot().totalDequeued()).isEqualTo(1L);
  }

  @Test
  void stopsAcceptingEventsAfterClose() {
    BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("postgres", 2);

    queue.close();

    assertThat(queue.enqueue("a")).isFalse();
    assertThat(queue.pollNow()).isEmpty();
  }

  @Test
  void reportsPausedSourceFetchingWhenQueueIsFullUntilConsumerDrains() throws Exception {
    BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("mysql", 1);
    assertThat(queue.enqueue("first")).isTrue();

    CountDownLatch producerStarted = new CountDownLatch(1);
    CountDownLatch producerFinished = new CountDownLatch(1);
    AtomicReference<Throwable> producerFailure = new AtomicReference<>();
    Thread producer =
        Thread.ofVirtual()
            .unstarted(
                () -> {
                  producerStarted.countDown();
                  try {
                    queue.enqueue("second");
                  } catch (Throwable failure) {
                    producerFailure.set(failure);
                  } finally {
                    producerFinished.countDown();
                  }
                });
    producer.start();
    producerStarted.await();

    awaitPaused(queue);
    SourceFlowControlSnapshot paused = queue.snapshot();
    assertThat(paused.mode()).isEqualTo(SourceFlowControlSnapshot.Mode.BOUNDED_QUEUE);
    assertThat(paused.queueFull()).isTrue();
    assertThat(paused.sourceFetchPaused()).isTrue();
    assertThat(paused.queueDepth()).isEqualTo(1);

    assertThat(queue.pollNow()).contains("first");
    producerFinished.await();
    assertThat(producerFailure.get()).isNull();

    assertThat(queue.pollNow()).contains("second");
    awaitResumed(queue);

    SourceFlowControlSnapshot resumed = queue.snapshot();
    assertThat(resumed.sourceFetchPaused()).isFalse();
    assertThat(resumed.totalPauseCount()).isEqualTo(1L);
    assertThat(resumed.totalPausedSeconds()).isGreaterThan(0.0d);
    assertThat(resumed.totalEnqueued()).isEqualTo(2L);
    assertThat(resumed.totalDequeued()).isEqualTo(2L);
  }

  @Test
  void keepsBackpressureLatchedUntilQueueDrainsBelowResumeThreshold() throws Exception {
    BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("mysql", 100);
    for (int index = 0; index < 100; index++) {
      assertThat(queue.enqueue("seed-" + index)).isTrue();
    }

    CountDownLatch producerFinished = new CountDownLatch(1);
    Thread producer =
        Thread.ofVirtual()
            .unstarted(
                () -> {
                  try {
                    queue.enqueue("extra");
                  } finally {
                    producerFinished.countDown();
                  }
                });
    producer.start();

    awaitPaused(queue);
    assertThat(queue.pollNow()).contains("seed-0");
    producerFinished.await();

    SourceFlowControlSnapshot stillPaused = queue.snapshot();
    assertThat(stillPaused.sourceFetchPaused()).isTrue();
    assertThat(stillPaused.queueDepth()).isEqualTo(100);

    for (int index = 1; index <= 12; index++) {
      assertThat(queue.pollNow()).contains("seed-" + index);
    }
    awaitResumed(queue);
    SourceFlowControlSnapshot resumed = queue.snapshot();
    assertThat(resumed.sourceFetchPaused()).isFalse();
    assertThat(resumed.queueDepth()).isLessThanOrEqualTo(88);
    assertThat(resumed.totalPauseCount()).isEqualTo(1L);
  }

  @Test
  void rejectsSecondConsumerThreadWhenSingleConsumerInvariantIsAsserted() throws Exception {
    BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("mysql", 2);
    // First caller (this test thread) claims the consumer slot.
    queue.assertSingleConsumer();
    queue.assertSingleConsumer(); // idempotent on same thread

    AtomicReference<Throwable> failure = new AtomicReference<>();
    Thread other =
        Thread.ofVirtual()
            .unstarted(
                () -> {
                  try {
                    queue.assertSingleConsumer();
                  } catch (Throwable t) {
                    failure.set(t);
                  }
                });
    other.start();
    other.join();

    assertThat(failure.get())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("single-consumer invariant");
  }

  @Test
  void singleConsumerAssertionIsOffByDefaultOnPollNow() {
    // Default JVM run must not have -Ddblog.assertions=true, so pollNow() must not trip
    // even when two different threads drain. This guards against accidentally enabling
    // the check in production builds.
    assertThat(BoundedSourceEventQueue.ASSERT_SINGLE_CONSUMER).isFalse();

    BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("mysql", 2);
    queue.enqueue("a");
    queue.enqueue("b");

    assertThat(queue.pollNow()).contains("a");
    AtomicReference<Throwable> failure = new AtomicReference<>();
    Thread other =
        Thread.ofVirtual()
            .unstarted(
                () -> {
                  try {
                    assertThat(queue.pollNow()).contains("b");
                  } catch (Throwable t) {
                    failure.set(t);
                  }
                });
    other.start();
    try {
      other.join();
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new AssertionError(ex);
    }
    assertThat(failure.get()).isNull();
  }

  @Test
  void unblocksProducerPromptlyWhenMarkFailedIsCalledWhileQueueIsFull() throws Exception {
    // Reproduces the deadlock class where a producer thread is blocked on a full queue and the
    // upstream transport has hit a fatal failure. Without markFailed the producer would spin on
    // offer(..., 100ms) until close() is called externally — and close() is usually driven by
    // the consumer, which may itself be stuck. markFailed makes the producer exit on its next
    // offer-retry boundary.
    BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("mysql", 1);
    assertThat(queue.enqueue("first")).isTrue();

    AtomicReference<Boolean> producerResult = new AtomicReference<>();
    CountDownLatch producerStarted = new CountDownLatch(1);
    Thread producer =
        Thread.ofVirtual()
            .unstarted(
                () -> {
                  producerStarted.countDown();
                  producerResult.set(queue.enqueue("second-should-block"));
                });
    producer.start();

    assertThat(producerStarted.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    awaitPaused(queue);

    long t0 = System.nanoTime();
    queue.markFailed(new java.io.IOException("simulated disconnect"));

    producer.join(java.time.Duration.ofSeconds(2).toMillis());
    assertThat(producer.isAlive()).isFalse();
    long elapsedMillis = java.time.Duration.ofNanos(System.nanoTime() - t0).toMillis();

    assertThat(producerResult.get()).isFalse();
    // Should unblock within one offer-retry boundary (100ms) plus scheduler jitter. 800ms is a
    // generous ceiling that still catches regressions that reintroduce the deadlock.
    assertThat(elapsedMillis).isLessThan(800L);

    // After markFailed, fresh enqueues fail fast rather than block.
    long enqueueStart = System.nanoTime();
    assertThat(queue.enqueue("late")).isFalse();
    long enqueueElapsedMillis = java.time.Duration.ofNanos(System.nanoTime() - enqueueStart).toMillis();
    assertThat(enqueueElapsedMillis).isLessThan(100L);
  }

  @Test
  @Timeout(value = 15, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void neverReportsNegativeDepthUnderConcurrentEnqueueAndPoll() throws Exception {
    int capacity = 4;
    int totalItems = 100_000;
    BoundedSourceEventQueue<Integer> queue = new BoundedSourceEventQueue<>("mysql-depth", capacity);
    AtomicBoolean done = new AtomicBoolean(false);
    AtomicInteger minDepth = new AtomicInteger(Integer.MAX_VALUE);
    AtomicInteger minSnapshotDepth = new AtomicInteger(Integer.MAX_VALUE);
    AtomicInteger maxObservedDepth = new AtomicInteger(0);
    AtomicReference<Throwable> workerFailure = new AtomicReference<>();

    Thread producer =
        new Thread(
            () -> {
              try {
                for (int i = 0; i < totalItems; i++) {
                  if (!queue.enqueue(i)) {
                    break;
                  }
                }
              } catch (Throwable failure) {
                workerFailure.compareAndSet(null, failure);
              } finally {
                done.set(true);
              }
            },
            "queue-depth-producer");

    Thread observer =
        new Thread(
            () -> {
              try {
                while (!done.get() || queue.depth() > 0) {
                  int d = queue.depth();
                  minDepth.accumulateAndGet(d, Math::min);
                  maxObservedDepth.accumulateAndGet(d, Math::max);
                  int sd = queue.snapshot().queueDepth();
                  minSnapshotDepth.accumulateAndGet(sd, Math::min);
                }
              } catch (Throwable failure) {
                workerFailure.compareAndSet(null, failure);
              }
            },
            "queue-depth-observer");

    producer.start();
    observer.start();

    int consumed = 0;
    while (consumed < totalItems) {
      if (queue.pollNow().isPresent()) {
        consumed++;
      }
      int d = queue.depth();
      minDepth.accumulateAndGet(d, Math::min);
      maxObservedDepth.accumulateAndGet(d, Math::max);
    }

    producer.join(5000);
    observer.join(5000);
    assertThat(workerFailure.get()).isNull();
    assertThat(minDepth.get()).as("queue.depth() must never go negative").isGreaterThanOrEqualTo(0);
    assertThat(minSnapshotDepth.get())
        .as("snapshot().queueDepth() must never go negative")
        .isGreaterThanOrEqualTo(0);
    assertThat(maxObservedDepth.get()).isLessThanOrEqualTo(capacity);
    assertThat(queue.depth()).isZero();
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void rateLimitsBackpressureWarnAndInfoLogsDuringRapidOscillations() throws Exception {
    Logger logger =
        (Logger)
            LoggerFactory.getLogger(
                "io.github.aandreakis.dblog.runtime.mysql-ratelimit.sourceflow");
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    Level previousLevel = logger.getLevel();
    logger.setLevel(Level.INFO);
    logger.addAppender(appender);
    try {
      BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("mysql-ratelimit", 1);
      int cycles = 5;
      for (int cycle = 0; cycle < cycles; cycle++) {
        assertThat(queue.enqueue("seed-" + cycle)).isTrue();
        CountDownLatch producerFinished = new CountDownLatch(1);
        String nextItem = "blocked-" + cycle;
        Thread producer =
            Thread.ofVirtual()
                .unstarted(
                    () -> {
                      try {
                        queue.enqueue(nextItem);
                      } finally {
                        producerFinished.countDown();
                      }
                    });
        producer.start();
        awaitPaused(queue);
        assertThat(queue.pollNow()).contains("seed-" + cycle);
        producerFinished.await();
        assertThat(queue.pollNow()).contains(nextItem);
        awaitResumed(queue);
      }

      assertThat(queue.snapshot().totalPauseCount()).isEqualTo(cycles);
      long warnCount =
          appender.list.stream().filter(event -> event.getLevel() == Level.WARN).count();
      long infoCount =
          appender.list.stream().filter(event -> event.getLevel() == Level.INFO).count();
      assertThat(warnCount)
          .as("rapid backpressure pauses within the rate-limit window must emit only 1 WARN log")
          .isEqualTo(1L);
      assertThat(infoCount)
          .as("rapid backpressure resumes within the rate-limit window must emit only 1 INFO log")
          .isEqualTo(1L);
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(previousLevel);
      appender.stop();
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void logsAgainWithSuppressedCountAfterBackpressureLogIntervalElapses() throws Exception {
    Logger logger =
        (Logger)
            LoggerFactory.getLogger(
                "io.github.aandreakis.dblog.runtime.mysql-ratelimit-clock.sourceflow");
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    Level previousLevel = logger.getLevel();
    logger.setLevel(Level.INFO);
    logger.addAppender(appender);
    try {
      java.util.concurrent.atomic.AtomicLong nowNanos = new java.util.concurrent.atomic.AtomicLong(0L);
      BoundedSourceEventQueue<String> queue =
          new BoundedSourceEventQueue<>(
              "mysql-ratelimit-clock", 1, Duration.ofSeconds(10), nowNanos::get);

      for (int cycle = 0; cycle < 3; cycle++) {
        if (cycle == 2) {
          nowNanos.addAndGet(Duration.ofSeconds(10).toNanos());
        }
        assertThat(queue.enqueue("seed-" + cycle)).isTrue();
        CountDownLatch producerFinished = new CountDownLatch(1);
        String nextItem = "blocked-" + cycle;
        Thread producer =
            Thread.ofVirtual()
                .unstarted(
                    () -> {
                      try {
                        queue.enqueue(nextItem);
                      } finally {
                        producerFinished.countDown();
                      }
                    });
        producer.start();
        awaitPaused(queue);
        assertThat(queue.pollNow()).contains("seed-" + cycle);
        producerFinished.await();
        assertThat(queue.pollNow()).contains(nextItem);
        awaitResumed(queue);
      }

      List<ILoggingEvent> warns =
          appender.list.stream().filter(event -> event.getLevel() == Level.WARN).toList();
      List<ILoggingEvent> infos =
          appender.list.stream().filter(event -> event.getLevel() == Level.INFO).toList();
      assertThat(warns).hasSize(2);
      assertThat(warns.get(1).getFormattedMessage()).contains("suppressedPauseLogs=1");
      assertThat(infos).hasSize(2);
      assertThat(infos.get(1).getFormattedMessage()).contains("suppressedResumeLogs=1");
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(previousLevel);
      appender.stop();
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void clearsBlockedProducerAndBackpressureWhenBlockedEnqueueIsInterrupted() throws Exception {
    BoundedSourceEventQueue<String> queue = new BoundedSourceEventQueue<>("mysql-interrupt", 1);
    assertThat(queue.enqueue("first")).isTrue();

    AtomicReference<Throwable> producerFailure = new AtomicReference<>();
    CountDownLatch producerFinished = new CountDownLatch(1);
    Thread producer =
        new Thread(
            () -> {
              try {
                queue.enqueue("second-blocked");
              } catch (Throwable failure) {
                producerFailure.set(failure);
              } finally {
                producerFinished.countDown();
              }
            },
            "queue-interrupt-producer");
    producer.start();
    awaitPaused(queue);

    producer.interrupt();
    assertThat(producerFinished.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    assertThat(producerFailure.get())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Interrupted");

    assertThat(queue.pollNow()).contains("first");
    assertThat(queue.depth()).isZero();
    assertThat(queue.snapshot().sourceFetchPaused())
        .as("interrupting a blocked producer must not leak blockedProducers or latch backpressure")
        .isFalse();
  }

  private static void awaitPaused(BoundedSourceEventQueue<?> queue) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (System.nanoTime() < deadline) {
      if (queue.snapshot().sourceFetchPaused()) {
        return;
      }
      Thread.sleep(10L);
    }
    throw new IllegalStateException("Timed out waiting for bounded queue pause state");
  }

  private static void awaitResumed(BoundedSourceEventQueue<?> queue) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (System.nanoTime() < deadline) {
      if (!queue.snapshot().sourceFetchPaused()) {
        return;
      }
      Thread.sleep(10L);
    }
    throw new IllegalStateException("Timed out waiting for bounded queue resume state");
  }
}
