package io.github.aandreakis.dblog.controlplane.service;

import io.github.aandreakis.dblog.core.model.ChangeEvent;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Asynchronous wrapper around a control-plane event store so runtime append paths do not pay
 * per-event recording cost on the caller thread.
 *
 * <p>Pending batches are buffered in a bounded queue. When the queue is full, the oldest queued
 * batch is evicted and tracked via {@link #droppedBatchCount()} / {@link #droppedEventCount()}
 * rather than growing without bound or stalling the caller thread. Control-plane reads wait briefly
 * for in-flight batches to drain and fall back cleanly to the delegate's consistent in-memory
 * snapshot if writer backlog exceeds the read wait budget.
 */
public final class AsyncControlPlaneEventStore implements ControlPlaneEventStore, AutoCloseable {
  private static final Logger log = LoggerFactory.getLogger(AsyncControlPlaneEventStore.class);

  static final int DEFAULT_QUEUE_CAPACITY = 2048;
  static final Duration DEFAULT_READ_AWAIT_TIMEOUT = Duration.ofMillis(250);
  static final Duration DEFAULT_CLOSE_DRAIN_TIMEOUT = Duration.ofSeconds(5);
  private static final long FORCE_STOP_JOIN_TIMEOUT_MILLIS = 500L;

  private final ControlPlaneEventStore delegate;
  private final int queueCapacity;
  private final Duration readAwaitTimeout;
  private final Duration closeDrainTimeout;
  private final ReentrantLock lock = new ReentrantLock();
  private final Condition stateChanged = lock.newCondition();
  private final ArrayDeque<RecordBatch> pending;
  private final AtomicBoolean closed = new AtomicBoolean(false);
  private final AtomicLong droppedBatches = new AtomicLong();
  private final AtomicLong droppedEvents = new AtomicLong();
  private final Thread workerThread;

  private long enqueuedSeq;
  private long completedSeq;
  private boolean shutdown;
  private boolean forceStop;
  private boolean workerStopped;
  private boolean delegateCloseOwnedByWorker;
  private boolean delegateClosed;

  public AsyncControlPlaneEventStore(ControlPlaneEventStore delegate) {
    this(delegate, DEFAULT_QUEUE_CAPACITY, DEFAULT_READ_AWAIT_TIMEOUT, DEFAULT_CLOSE_DRAIN_TIMEOUT);
  }

  public AsyncControlPlaneEventStore(ControlPlaneEventStore delegate, int queueCapacity) {
    this(delegate, queueCapacity, DEFAULT_READ_AWAIT_TIMEOUT, DEFAULT_CLOSE_DRAIN_TIMEOUT);
  }

  AsyncControlPlaneEventStore(
      ControlPlaneEventStore delegate, int queueCapacity, Duration readAwaitTimeout) {
    this(delegate, queueCapacity, readAwaitTimeout, DEFAULT_CLOSE_DRAIN_TIMEOUT);
  }

  AsyncControlPlaneEventStore(
      ControlPlaneEventStore delegate,
      int queueCapacity,
      Duration readAwaitTimeout,
      Duration closeDrainTimeout) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
    if (queueCapacity <= 0) {
      throw new IllegalArgumentException("queueCapacity must be > 0");
    }
    Objects.requireNonNull(readAwaitTimeout, "readAwaitTimeout");
    if (readAwaitTimeout.isNegative()) {
      throw new IllegalArgumentException("readAwaitTimeout must be >= 0");
    }
    Objects.requireNonNull(closeDrainTimeout, "closeDrainTimeout");
    if (closeDrainTimeout.isNegative()) {
      throw new IllegalArgumentException("closeDrainTimeout must be >= 0");
    }
    this.queueCapacity = queueCapacity;
    this.readAwaitTimeout = readAwaitTimeout;
    this.closeDrainTimeout = closeDrainTimeout;
    this.pending = new ArrayDeque<>(Math.min(queueCapacity, 64));
    this.workerThread =
        Thread.ofVirtual()
            .name("dblog-controlplane-events-", 0)
            .start(this::runWorker);
  }

  public int queueCapacity() {
    return queueCapacity;
  }

  public long droppedBatchCount() {
    return droppedBatches.get();
  }

  public long droppedEventCount() {
    return droppedEvents.get();
  }

  int pendingBatchCount() {
    lock.lock();
    try {
      return pending.size();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void record(String stageLabel, List<ChangeEvent> events) {
    Objects.requireNonNull(stageLabel, "stageLabel");
    List<ChangeEvent> snapshot = List.copyOf(Objects.requireNonNull(events, "events"));
    if (snapshot.isEmpty() || closed.get()) {
      return;
    }
    lock.lock();
    try {
      if (shutdown || forceStop || workerStopped || closed.get()) {
        return;
      }
      while (pending.size() >= queueCapacity) {
        RecordBatch evicted = pending.pollFirst();
        if (evicted != null) {
          droppedBatches.incrementAndGet();
          droppedEvents.addAndGet(evicted.events().size());
        }
      }
      long sequence = ++enqueuedSeq;
      pending.addLast(new RecordBatch(sequence, stageLabel, snapshot));
      stateChanged.signalAll();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public List<RecordedEvent> recentEvents(int limit) {
    awaitQuietDrain(readAwaitTimeout);
    return delegate.recentEvents(limit);
  }

  @Override
  public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
    awaitQuietDrain(readAwaitTimeout);
    return delegate.recentEventsForTable(tableDisplayName, limit);
  }

  @Override
  public List<TableEventSummary> tableSummaries() {
    awaitQuietDrain(readAwaitTimeout);
    return delegate.tableSummaries();
  }

  @Override
  public int recentEventWindowSize() {
    awaitQuietDrain(readAwaitTimeout);
    return delegate.recentEventWindowSize();
  }

  @Override
  public long cumulativeEventsObserved() {
    awaitQuietDrain(readAwaitTimeout);
    return delegate.cumulativeEventsObserved();
  }

  @Override
  public void close() throws Exception {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    lock.lock();
    try {
      shutdown = true;
      stateChanged.signalAll();
    } finally {
      lock.unlock();
    }
    boolean callerInterrupted = Thread.interrupted();
    try {
      if (!callerInterrupted && !closeDrainTimeout.isZero()) {
        try {
          long drainNanos = closeDrainTimeout.toNanos();
          workerThread.join(drainNanos / 1_000_000L, (int) (drainNanos % 1_000_000L));
        } catch (InterruptedException interrupted) {
          callerInterrupted = true;
        }
      }
      if (workerThread.isAlive()) {
        lock.lock();
        try {
          forceStop = true;
          dropAllPendingLocked();
          stateChanged.signalAll();
        } finally {
          lock.unlock();
        }
        workerThread.interrupt();
        long deadlineNanos =
            System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(FORCE_STOP_JOIN_TIMEOUT_MILLIS);
        while (workerThread.isAlive()) {
          long remainingNanos = deadlineNanos - System.nanoTime();
          if (remainingNanos <= 0L) {
            break;
          }
          try {
            workerThread.join(remainingNanos / 1_000_000L, (int) (remainingNanos % 1_000_000L));
          } catch (InterruptedException interrupted) {
            callerInterrupted = true;
          }
        }
      }
      boolean closeDelegateHere = false;
      lock.lock();
      try {
        if (workerStopped) {
          if (!delegateClosed) {
            delegateClosed = true;
            closeDelegateHere = true;
          }
        } else {
          delegateCloseOwnedByWorker = true;
        }
      } finally {
        lock.unlock();
      }
      if (closeDelegateHere && delegate instanceof AutoCloseable closeable) {
        closeable.close();
      } else if (!closeDelegateHere && delegate instanceof AutoCloseable) {
        log.warn(
            "control-plane event store worker remained active past {} ms force-stop join timeout,"
                + " transferring delegate close to worker exit",
            FORCE_STOP_JOIN_TIMEOUT_MILLIS);
      }
    } finally {
      if (callerInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void runWorker() {
    try {
      while (true) {
        RecordBatch batch;
        lock.lock();
        try {
          while (pending.isEmpty() && !shutdown && !forceStop) {
            try {
              stateChanged.await();
            } catch (InterruptedException ignored) {
              if (shutdown || forceStop) {
                break;
              }
            }
          }
          if (forceStop || (shutdown && Thread.currentThread().isInterrupted())) {
            return;
          }
          batch = pending.pollFirst();
          if (batch == null) {
            if (shutdown) {
              return;
            }
            continue;
          }
        } finally {
          lock.unlock();
        }
        try {
          delegate.record(batch.stageLabel(), batch.events());
        } catch (RuntimeException failure) {
          log.warn(
              "control-plane event recording failed for stage={}: {}",
              batch.stageLabel(),
              failure.getMessage(),
              failure);
        }
        lock.lock();
        try {
          completedSeq = batch.sequence();
          stateChanged.signalAll();
        } finally {
          lock.unlock();
        }
      }
    } finally {
      boolean closeDelegateHere = false;
      lock.lock();
      try {
        dropAllPendingLocked();
        workerStopped = true;
        if (delegateCloseOwnedByWorker && !delegateClosed) {
          delegateClosed = true;
          closeDelegateHere = true;
        }
        stateChanged.signalAll();
      } finally {
        lock.unlock();
      }
      if (closeDelegateHere && delegate instanceof AutoCloseable closeable) {
        try {
          closeable.close();
        } catch (Exception failure) {
          log.warn(
              "deferred close of control-plane event store delegate failed: {}",
              failure.getMessage(),
              failure);
        }
      }
    }
  }

  private void dropAllPendingLocked() {
    while (!pending.isEmpty()) {
      RecordBatch dropped = pending.pollFirst();
      droppedBatches.incrementAndGet();
      droppedEvents.addAndGet(dropped.events().size());
    }
  }

  private void awaitQuietDrain(Duration timeout) {
    long remainingNanos = timeout.toNanos();
    lock.lock();
    try {
      long targetSeq = enqueuedSeq;
      while (completedSeq < targetSeq && !workerStopped && !forceStop) {
        if (remainingNanos <= 0L) {
          return;
        }
        try {
          remainingNanos = stateChanged.awaitNanos(remainingNanos);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    } finally {
      lock.unlock();
    }
  }

  private record RecordBatch(long sequence, String stageLabel, List<ChangeEvent> events) {}
}
