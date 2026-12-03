package io.github.aandreakis.dblog.tap;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class TapQueueTests {

  @Test
  void queueFullSinceNanosPreservesContinuousSaturationAcrossSlowSingleLineDrains()
      throws Exception {
    TapQueue queue = new TapQueue(16);
    for (int i = 0; i < 16; i++) {
      queue.put(("seed-" + i + "\n").getBytes(StandardCharsets.UTF_8));
    }
    assertThat(queue.queueFullSinceNanos()).isEqualTo(-1L);

    ExecutorService producerExec = Executors.newSingleThreadExecutor();
    CountDownLatch startedPuttingOverflow = new CountDownLatch(1);
    AtomicInteger overflowCompleted = new AtomicInteger();
    try {
      Future<?> producer =
          producerExec.submit(
              () -> {
                startedPuttingOverflow.countDown();
                try {
                  for (int i = 0; i < 4; i++) {
                    queue.put(("overflow-" + i + "\n").getBytes(StandardCharsets.UTF_8));
                    overflowCompleted.incrementAndGet();
                  }
                } catch (InterruptedException interrupted) {
                  Thread.currentThread().interrupt();
                }
              });

      assertThat(startedPuttingOverflow.await(2, TimeUnit.SECONDS)).isTrue();
      long initialFullSince = awaitQueueFullTimestamp(queue, 2_000L);
      assertThat(initialFullSince).isNotEqualTo(-1L);

      // Drain one line at a time while the producer immediately refills back to capacity.
      // Saturation is continuous, so queueFullSinceNanos must keep the original timestamp
      // rather than resetting on every single completed put().
      for (int step = 0; step < 3; step++) {
        Thread.sleep(25);
        byte[] drained = queue.poll(1, TimeUnit.SECONDS);
        assertThat(drained).isNotNull();
        int expectedCompleted = step + 1;
        awaitCondition(() -> overflowCompleted.get() >= expectedCompleted, 2_000L);
        Thread.sleep(15);
        assertThat(queue.queueFullSinceNanos())
            .as("queueFullSinceNanos must not reset during continuous saturation at step %d", step)
            .isEqualTo(initialFullSince);
      }

      // Let the final overflow item enter and finish the producer batch.
      assertThat(queue.poll(1, TimeUnit.SECONDS)).isNotNull();
      producer.get(2, TimeUnit.SECONDS);

      // Once the subscriber catches up and drains the queue, saturation clears.
      while (queue.poll(20, TimeUnit.MILLISECONDS) != null) {
        // drain all remaining items
      }
      assertThat(queue.depth()).isZero();
      assertThat(queue.queueFullSinceNanos()).isEqualTo(-1L);
    } finally {
      producerExec.shutdownNow();
    }
  }

  @Test
  void staleSubscriberTokenCannotStealLinesAfterDisplacement() throws Exception {
    TapQueue queue = new TapQueue(16);
    long token1 = queue.activateSubscriber();
    long token2 = queue.activateSubscriber();

    queue.put("line-for-token2\n".getBytes(StandardCharsets.UTF_8));

    assertThat(queue.poll(token1, 50, TimeUnit.MILLISECONDS)).isNull();
    assertThat(queue.depth()).isEqualTo(1);

    byte[] polled = queue.poll(token2, 50, TimeUnit.MILLISECONDS);
    assertThat(polled).isNotNull();
    assertThat(new String(polled, StandardCharsets.UTF_8)).isEqualTo("line-for-token2\n");
    assertThat(queue.depth()).isZero();
  }

  @Test
  void waitingSubscriberUnblocksImmediatelyWhenDisplacedOrDeactivated() throws Exception {
    TapQueue queue = new TapQueue(16);
    long token1 = queue.activateSubscriber();

    ExecutorService exec = Executors.newSingleThreadExecutor();
    try {
      Future<byte[]> waitingPoll =
          exec.submit(() -> queue.poll(token1, 10, TimeUnit.SECONDS));
      Thread.sleep(25);

      long token2 = queue.activateSubscriber();
      assertThat(waitingPoll.get(1, TimeUnit.SECONDS)).isNull();

      Future<byte[]> waitingPoll2 =
          exec.submit(() -> queue.poll(token2, 10, TimeUnit.SECONDS));
      Thread.sleep(25);

      queue.deactivateAllSubscribers();
      assertThat(waitingPoll2.get(1, TimeUnit.SECONDS)).isNull();
    } finally {
      exec.shutdownNow();
    }
  }

  @Test
  void saturationClearsOnlyAfterDrainingToResumeThresholdWithNoWaitingProducers() throws Exception {
    java.util.concurrent.atomic.AtomicLong clock = new java.util.concurrent.atomic.AtomicLong(1_000L);
    TapQueue queue = new TapQueue(16, clock::get);
    for (int i = 0; i < 16; i++) {
      queue.put(("item-" + i + "\n").getBytes(StandardCharsets.UTF_8));
    }
    assertThat(queue.offer("overflow\n".getBytes(StandardCharsets.UTF_8))).isFalse();
    assertThat(queue.queueFullSinceNanos()).isEqualTo(1_000L);

    // Draining down to 9 (> capacity/2 = 8) keeps saturation timestamp intact.
    clock.set(5_000L);
    for (int i = 0; i < 7; i++) {
      assertThat(queue.poll(50, TimeUnit.MILLISECONDS)).isNotNull();
    }
    assertThat(queue.depth()).isEqualTo(9);
    assertThat(queue.queueFullSinceNanos()).isEqualTo(1_000L);

    // Draining one more line crosses resumeDepthThreshold (8) and clears saturation.
    assertThat(queue.poll(50, TimeUnit.MILLISECONDS)).isNotNull();
    assertThat(queue.depth()).isEqualTo(8);
    assertThat(queue.queueFullSinceNanos()).isEqualTo(-1L);
  }

  @Test
  void deactivateSubscriberUnblocksBlockedFullProducerWithoutInterrupt() throws Exception {
    TapQueue queue = new TapQueue(16);
    long token = queue.activateSubscriber();
    for (int i = 0; i < 16; i++) {
      queue.put(("item-" + i + "\n").getBytes(StandardCharsets.UTF_8));
    }

    ExecutorService producerExec = Executors.newSingleThreadExecutor();
    CountDownLatch started = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean interrupted =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    try {
      Future<?> producer =
          producerExec.submit(
              () -> {
                started.countDown();
                try {
                  queue.put("overflow\n".getBytes(StandardCharsets.UTF_8));
                } catch (InterruptedException ex) {
                  interrupted.set(true);
                  Thread.currentThread().interrupt();
                }
              });
      assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
      assertThat(awaitQueueFullTimestamp(queue, 2_000L)).isNotEqualTo(-1L);

      queue.deactivateSubscriber(token);

      producer.get(1, TimeUnit.SECONDS);
      assertThat(interrupted.get()).isFalse();
    } finally {
      producerExec.shutdownNow();
    }
  }

  @Test
  void stopUnblocksBlockedFullProducerEvenWithoutPriorSubscriber() throws Exception {
    TapQueue queue = new TapQueue(16);
    for (int i = 0; i < 16; i++) {
      queue.put(("item-" + i + "\n").getBytes(StandardCharsets.UTF_8));
    }

    ExecutorService producerExec = Executors.newSingleThreadExecutor();
    CountDownLatch started = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean interrupted =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    try {
      Future<?> producer =
          producerExec.submit(
              () -> {
                started.countDown();
                try {
                  queue.put("overflow\n".getBytes(StandardCharsets.UTF_8));
                } catch (InterruptedException ex) {
                  interrupted.set(true);
                  Thread.currentThread().interrupt();
                }
              });
      assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
      assertThat(awaitQueueFullTimestamp(queue, 2_000L)).isNotEqualTo(-1L);

      queue.stop();

      producer.get(1, TimeUnit.SECONDS);
      assertThat(interrupted.get()).isFalse();
    } finally {
      producerExec.shutdownNow();
    }
  }

  private static long awaitQueueFullTimestamp(TapQueue queue, long timeoutMs)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (System.nanoTime() < deadline) {
      long ts = queue.queueFullSinceNanos();
      if (ts != -1L) {
        return ts;
      }
      Thread.sleep(5);
    }
    return queue.queueFullSinceNanos();
  }

  private static void awaitCondition(java.util.function.BooleanSupplier condition, long timeoutMs)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(5);
    }
  }
}
