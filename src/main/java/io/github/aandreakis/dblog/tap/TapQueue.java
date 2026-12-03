package io.github.aandreakis.dblog.tap;

import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bounded byte-array queue sitting between the pump thread (producer) and the HTTP streaming
 * thread (consumer). Deliberately small so the TUI's pace reaches back to the producer as
 * backpressure; {@link #put(byte[])} blocks when the queue is full so the pump stalls until the
 * subscriber drains space.
 *
 * <p>The producer records the start of a continuous saturation episode in
 * {@link #queueFullSinceNanos()}. Saturation remains active while producers are waiting or the
 * queue depth stays above the resume low-water mark ({@code capacity / 2}), clearing only once
 * no producers are blocked and the subscriber has drained back down to {@code <= capacity / 2}.
 * This prevents slow single-line draining from resetting the saturation timer on every line and
 * restores accurate {@code stream.standby} / {@code stream.resumed} wire events.
 *
 * <p>HTTP streaming consumers poll with a monotonically assigned subscriber token obtained from
 * {@link #activateSubscriber()}. As soon as a new subscriber activates or subscribers are
 * deactivated, stale tokens immediately receive {@code null} from
 * {@link #poll(long, long, TimeUnit)} and can never steal lines from the active subscriber.
 */
final class TapQueue {
  private static final Logger log = LoggerFactory.getLogger(TapQueue.class);
  private static final long NOT_FULL = -1L;
  private static final long NO_SUBSCRIBER = 0L;

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition notEmpty = lock.newCondition();
  private final Condition notFull = lock.newCondition();
  private final ArrayDeque<byte[]> items;
  private final int capacity;
  private final int resumeDepthThreshold;
  private final LongSupplier nanoClock;
  private final AtomicBoolean firstBlockWarned = new AtomicBoolean(false);

  private volatile long queueFullSinceNanos = NOT_FULL;
  private int waitingProducers = 0;
  private long nextSubscriberToken = 0L;
  private long activeSubscriberToken = NO_SUBSCRIBER;
  private boolean hadActiveSubscriber = false;
  private boolean stopped = false;

  TapQueue(int capacity) {
    this(capacity, System::nanoTime);
  }

  TapQueue(int capacity, LongSupplier nanoClock) {
    if (capacity < 16) {
      throw new IllegalArgumentException("queue capacity must be >= 16, got " + capacity);
    }
    this.capacity = capacity;
    this.resumeDepthThreshold = capacity / 2;
    this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
    this.items = new ArrayDeque<>(capacity);
  }

  int capacity() {
    return capacity;
  }

  int depth() {
    lock.lock();
    try {
      return items.size();
    } finally {
      lock.unlock();
    }
  }

  long activateSubscriber() {
    lock.lock();
    try {
      long token = ++nextSubscriberToken;
      activeSubscriberToken = token;
      hadActiveSubscriber = true;
      notEmpty.signalAll();
      return token;
    } finally {
      lock.unlock();
    }
  }

  void deactivateSubscriber(long token) {
    lock.lock();
    try {
      if (activeSubscriberToken == token) {
        activeSubscriberToken = NO_SUBSCRIBER;
        notEmpty.signalAll();
        notFull.signalAll();
      }
    } finally {
      lock.unlock();
    }
  }

  void deactivateAllSubscribers() {
    lock.lock();
    try {
      activeSubscriberToken = NO_SUBSCRIBER;
      notEmpty.signalAll();
      notFull.signalAll();
    } finally {
      lock.unlock();
    }
  }

  void stop() {
    lock.lock();
    try {
      stopped = true;
      activeSubscriberToken = NO_SUBSCRIBER;
      notEmpty.signalAll();
      notFull.signalAll();
    } finally {
      lock.unlock();
    }
  }

  private boolean shouldUnblockFullProducerLocked() {
    return stopped || (hadActiveSubscriber && activeSubscriberToken == NO_SUBSCRIBER);
  }

  /**
   * Blocking enqueue used by the pump thread. Blocks until space is available while a subscriber
   * can drain, or unblocks and drops overflow lines when stopped or after an active subscriber
   * disconnects so cooperative shutdown never wedges the pump. Marks continuous saturation in
   * {@link #queueFullSinceNanos()} and logs a one-shot WARN the very first time the pump blocks on
   * a full queue.
   */
  void put(byte[] line) throws InterruptedException {
    Objects.requireNonNull(line, "line");
    boolean warnFirstBlock = false;
    lock.lockInterruptibly();
    try {
      if (stopped) {
        return;
      }
      if (items.size() < capacity) {
        items.addLast(line);
        maybeClearSaturationLocked();
        notEmpty.signalAll();
        return;
      }
      if (shouldUnblockFullProducerLocked()) {
        return;
      }
      markSaturatedLocked();
      warnFirstBlock = firstBlockWarned.compareAndSet(false, true);
    } finally {
      lock.unlock();
    }

    if (warnFirstBlock) {
      logFirstBlockWarning();
    }

    lock.lockInterruptibly();
    try {
      waitingProducers++;
      try {
        while (items.size() >= capacity) {
          if (shouldUnblockFullProducerLocked()) {
            return;
          }
          markSaturatedLocked();
          notFull.await();
        }
        if (stopped) {
          return;
        }
        items.addLast(line);
        notEmpty.signalAll();
      } finally {
        waitingProducers--;
        maybeClearSaturationLocked();
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * Non-blocking enqueue. Used for fire-and-forget events (heartbeats) where dropping on
   * contention is preferable to blocking the pump thread.
   */
  boolean offer(byte[] line) {
    Objects.requireNonNull(line, "line");
    lock.lock();
    try {
      if (stopped) {
        return false;
      }
      if (items.size() < capacity) {
        items.addLast(line);
        maybeClearSaturationLocked();
        notEmpty.signalAll();
        return true;
      }
      markSaturatedLocked();
      return false;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Subscriber-gated poll used by {@link TapHttpHandler}. Returns {@code null} immediately if
   * {@code subscriberToken} is no longer the active subscriber, guaranteeing a displaced client
   * can never steal queued lines from its successor.
   */
  byte[] poll(long subscriberToken, long timeout, TimeUnit unit) throws InterruptedException {
    if (subscriberToken <= NO_SUBSCRIBER) {
      return null;
    }
    long remainingNanos = unit.toNanos(timeout);
    lock.lockInterruptibly();
    try {
      while (true) {
        if (activeSubscriberToken != subscriberToken) {
          return null;
        }
        byte[] item = items.pollFirst();
        if (item != null) {
          maybeClearSaturationLocked();
          notFull.signal();
          return item;
        }
        if (remainingNanos <= 0L) {
          return null;
        }
        remainingNanos = notEmpty.awaitNanos(remainingNanos);
      }
    } finally {
      lock.unlock();
    }
  }

  byte[] poll(long timeout, TimeUnit unit) throws InterruptedException {
    long remainingNanos = unit.toNanos(timeout);
    lock.lockInterruptibly();
    try {
      while (true) {
        byte[] item = items.pollFirst();
        if (item != null) {
          maybeClearSaturationLocked();
          notFull.signal();
          return item;
        }
        if (remainingNanos <= 0L) {
          return null;
        }
        remainingNanos = notEmpty.awaitNanos(remainingNanos);
      }
    } finally {
      lock.unlock();
    }
  }

  long queueFullSinceNanos() {
    return queueFullSinceNanos;
  }

  private void markSaturatedLocked() {
    if (queueFullSinceNanos == NOT_FULL) {
      long now = nanoClock.getAsLong();
      queueFullSinceNanos = now == NOT_FULL ? 0L : now;
    }
  }

  private void maybeClearSaturationLocked() {
    if (queueFullSinceNanos != NOT_FULL
        && waitingProducers == 0
        && items.size() <= resumeDepthThreshold) {
      queueFullSinceNanos = NOT_FULL;
    }
  }

  private void logFirstBlockWarning() {
    log.warn(
        "DBLog tap queue is full (capacity={}). The pump thread is now blocked waiting for the"
            + " subscriber to drain. This is the intended educational backpressure mechanism;"
            + " attach a reader to GET /api/v1/tap/stream, or turn the tap off with"
            + " dblog.tap.enabled=false. This WARN fires once per queue lifetime; subsequent"
            + " stalls surface as stream.standby events on the wire.",
        capacity);
  }
}
