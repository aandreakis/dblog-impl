package io.github.aandreakis.dblog.runtime.host;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;
import java.util.Objects;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared reconnect loop for runtime log-stream reads on the final runtime surface.
 *
 * <p>This deliberately retries only {@link SQLException} read/open failures. Other runtime
 * failures, such as protocol drift or schema corruption, continue to fail closed.
 */
public final class RetryingRuntimeReadSupport<H extends AutoCloseable> implements AutoCloseable {
  private static final Logger log = LoggerFactory.getLogger(RetryingRuntimeReadSupport.class);
  private static final java.util.Map<MeterRegistry, ConcurrentMap<String, AtomicInteger>>
      RECONNECTING_GAUGES = Collections.synchronizedMap(new WeakHashMap<>());

  private final String adapterLabel;
  private final Duration reconnectBackoff;
  private final RuntimeHandleOpener<H> opener;
  private final FailureClassifier failureClassifier;
  private final RetryObserver retryObserver;
  private final Sleeper sleeper;
  private final Counter readFailureCounter;
  private final Counter reconnectAttemptCounter;
  private final Counter reconnectSuccessCounter;
  private final Counter reconnectFailureCounter;
  private final Counter reconnectDowntimeMillisCounter;
  private final AtomicInteger reconnecting;
  private final ReentrantLock operationLock = new ReentrantLock();
  private final Object stateLock = new Object();
  private final AtomicBoolean closed = new AtomicBoolean(false);

  private volatile H currentHandle;
  private volatile Throwable terminalFailure;
  private Thread reconnectingThread;

  public RetryingRuntimeReadSupport(
      MeterRegistry meterRegistry,
      String adapterLabel,
      H initialHandle,
      Duration reconnectBackoff,
      RuntimeHandleOpener<H> opener) {
    this(
        meterRegistry,
        adapterLabel,
        initialHandle,
        reconnectBackoff,
        opener,
        RuntimeFailureClassifier::classifySource,
        RetryObserver.noop(),
        Sleeper.threadSleep());
  }

  public RetryingRuntimeReadSupport(
      MeterRegistry meterRegistry,
      String adapterLabel,
      H initialHandle,
      Duration reconnectBackoff,
      RuntimeHandleOpener<H> opener,
      FailureClassifier failureClassifier,
      RetryObserver retryObserver,
      Sleeper sleeper) {
    MeterRegistry registry = Objects.requireNonNull(meterRegistry, "meterRegistry");
    this.adapterLabel = requireNonBlank(adapterLabel, "adapterLabel");
    this.currentHandle = Objects.requireNonNull(initialHandle, "initialHandle");
    this.reconnectBackoff = requirePositive(reconnectBackoff, "reconnectBackoff");
    this.opener = Objects.requireNonNull(opener, "opener");
    this.failureClassifier = Objects.requireNonNull(failureClassifier, "failureClassifier");
    this.retryObserver = Objects.requireNonNull(retryObserver, "retryObserver");
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
    Tags tags = Tags.of("adapter", this.adapterLabel);
    this.readFailureCounter =
        Counter.builder("dblog.runtime.source_log.read_failures.total")
            .tags(tags)
            .register(registry);
    this.reconnectAttemptCounter =
        Counter.builder("dblog.runtime.source_log.reconnect.attempts.total")
            .tags(tags)
            .register(registry);
    this.reconnectSuccessCounter =
        Counter.builder("dblog.runtime.source_log.reconnect.successes.total")
            .tags(tags)
            .register(registry);
    this.reconnectFailureCounter =
        Counter.builder("dblog.runtime.source_log.reconnect.failures.total")
            .tags(tags)
            .register(registry);
    this.reconnectDowntimeMillisCounter =
        Counter.builder("dblog.runtime.source_log.reconnect.downtime.millis.total")
            .tags(tags)
            .register(registry);
    this.reconnecting = reconnectingGauge(registry, this.adapterLabel);
  }

  /**
   * Runs a log read on the current handle. After a failure it reopens the handle and returns
   * {@code afterReopen} instead of repeating the read on the reopened handle, so the reopened
   * handle's first data reaches a caller that can see the run change first.
   */
  public <T> T readOrReopen(SqlHandleWork<H, T> readWork, T afterReopen)
      throws SQLException {
    Objects.requireNonNull(readWork, "readWork");
    operationLock.lock();
    try {
      H handle = requireCurrentHandle();
      try {
        return readWork.execute(handle);
      } catch (SQLException failure) {
        recoverAfterFailureLocked(failure);
        return afterReopen;
      }
    } finally {
      operationLock.unlock();
    }
  }

  public <T> T executeWithRetry(SqlHandleWork<H, T> work) throws SQLException {
    Objects.requireNonNull(work, "work");
    operationLock.lock();
    try {
      while (true) {
        H handle = requireCurrentHandle();
        try {
          return work.execute(handle);
        } catch (SQLException failure) {
          recoverAfterFailureLocked(failure);
        }
      }
    } finally {
      operationLock.unlock();
    }
  }

  public void recoverAfterFailure(SQLException failure) throws SQLException {
    Objects.requireNonNull(failure, "failure");
    operationLock.lock();
    try {
      recoverAfterFailureLocked(failure);
    } finally {
      operationLock.unlock();
    }
  }

  private void recoverAfterFailureLocked(SQLException failure) throws SQLException {
    if (closed.get()) {
      reconnecting.set(0);
      throw failure;
    }
    RuntimeFailureDisposition disposition = failureClassifier.classify(failure);
    if (disposition == RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH) {
      reconnecting.set(0);
      retryObserver.failed(failure);
      throw failure;
    }
    reconnectAfterReadFailure(failure);
  }

  public H currentHandle() {
    return currentHandle;
  }

  public H requireCurrentHandle() {
    H handle = currentHandle;
    if (handle != null) {
      return handle;
    }
    if (closed.get()) {
      throw new IllegalStateException(adapterLabel + " source runtime handle is closed");
    }
    Throwable failure = terminalFailure;
    if (failure != null) {
      throw new IllegalStateException(
          adapterLabel + " source runtime has no active handle after hard reconnect failure",
          failure);
    }
    throw new IllegalStateException(adapterLabel + " source runtime has no active handle");
  }

  @Override
  public void close() throws SQLException {
    H handleToClose;
    Thread threadToInterrupt;
    synchronized (stateLock) {
      closed.set(true);
      reconnecting.set(0);
      handleToClose = currentHandle;
      currentHandle = null;
      threadToInterrupt = reconnectingThread;
    }
    if (threadToInterrupt != null) {
      threadToInterrupt.interrupt();
    }
    closeHandleQuietly(handleToClose, null);
  }

  private void reconnectAfterReadFailure(SQLException readFailure) throws SQLException {
    readFailureCounter.increment();
    if (closed.get()) {
      reconnecting.set(0);
      throw closedDuringReconnectException(readFailure);
    }
    retryObserver.retrying(readFailure);
    reconnecting.set(1);
    log.warn(
        "{} source runtime operation failed, retrying reconnect every {} until the source becomes reachable again",
        adapterLabel,
        reconnectBackoff,
        readFailure);
    H previousHandle;
    synchronized (stateLock) {
      previousHandle = currentHandle;
      currentHandle = null;
    }
    closeHandleQuietly(previousHandle, readFailure);

    long reconnectStartedAtNanos = System.nanoTime();
    int attempt = 0;
    try {
      while (true) {
        synchronized (stateLock) {
          if (closed.get()) {
            reconnecting.set(0);
            throw closedDuringReconnectException(readFailure);
          }
          if (currentHandle != null) {
            return;
          }
          reconnectingThread = Thread.currentThread();
        }
        attempt++;
        reconnectAttemptCounter.increment();
        try {
          sleepBeforeRetry(readFailure);
          if (closed.get()) {
            reconnecting.set(0);
            throw closedDuringReconnectException(readFailure);
          }
          try {
            H reopened = opener.open();
            if (reopened == null) {
              throw new IllegalStateException(
                  adapterLabel + " source runtime opener returned a null handle");
            }
            boolean installed;
            synchronized (stateLock) {
              if (closed.get()) {
                installed = false;
              } else {
                currentHandle = reopened;
                terminalFailure = null;
                installed = true;
              }
            }
            if (!installed) {
              closeHandleQuietly(reopened, readFailure);
              reconnecting.set(0);
              throw closedDuringReconnectException(readFailure);
            }
            reconnectSuccessCounter.increment();
            reconnecting.set(0);
            retryObserver.recovered();
            log.info(
                "{} source runtime reconnect succeeded after {} attempt(s)",
                adapterLabel,
                attempt);
            return;
          } catch (SQLException reopenFailure) {
            if (closed.get()) {
              reconnecting.set(0);
              throw reopenFailure;
            }
            RuntimeFailureDisposition reopenDisposition =
                failureClassifier.classify(reopenFailure);
            if (reopenDisposition == RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH) {
              synchronized (stateLock) {
                terminalFailure = reopenFailure;
              }
              reconnecting.set(0);
              retryObserver.failed(reopenFailure);
              throw reopenFailure;
            }
            retryObserver.retrying(reopenFailure);
            reconnectFailureCounter.increment();
            log.warn(
                "{} source runtime reconnect attempt {} failed, retrying in {}",
                adapterLabel,
                attempt,
                reconnectBackoff,
                reopenFailure);
          } catch (RuntimeException reopenFailure) {
            synchronized (stateLock) {
              terminalFailure = reopenFailure;
            }
            reconnecting.set(0);
            retryObserver.failed(reopenFailure);
            throw reopenFailure;
          }
        } finally {
          synchronized (stateLock) {
            if (reconnectingThread == Thread.currentThread()) {
              reconnectingThread = null;
            }
          }
        }
      }
    } finally {
      reconnectDowntimeMillisCounter.increment(
          Math.max(0.0d, (System.nanoTime() - reconnectStartedAtNanos) / 1_000_000.0d));
    }
  }

  private SQLException closedDuringReconnectException(SQLException originalFailure) {
    SQLException failure =
        new SQLException(adapterLabel + " source runtime was closed during reconnect");
    if (originalFailure != null) {
      failure.addSuppressed(originalFailure);
    }
    synchronized (stateLock) {
      terminalFailure = failure;
    }
    return failure;
  }

  private void sleepBeforeRetry(SQLException originalFailure) throws SQLException {
    try {
      sleeper.sleep(reconnectBackoff);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      reconnecting.set(0);
      SQLException failure =
          new SQLException(
              adapterLabel + " source runtime reconnect loop was interrupted while waiting to retry",
              interrupted);
      failure.addSuppressed(originalFailure);
      synchronized (stateLock) {
        terminalFailure = failure;
      }
      throw failure;
    }
  }

  private void closeHandleQuietly(H handle, SQLException originalFailure) throws SQLException {
    if (handle == null) {
      return;
    }
    try {
      handle.close();
    } catch (Exception closeFailure) {
      if (originalFailure == null) {
        if (closeFailure instanceof SQLException sqlException) {
          throw sqlException;
        }
        throw new SQLException(
            adapterLabel + " source runtime handle close failed during shutdown", closeFailure);
      }
      originalFailure.addSuppressed(closeFailure);
    }
  }

  private static AtomicInteger reconnectingGauge(
      MeterRegistry meterRegistry, String adapterLabel) {
    synchronized (RECONNECTING_GAUGES) {
      return RECONNECTING_GAUGES
          .computeIfAbsent(meterRegistry, ignored -> new ConcurrentHashMap<>())
          .computeIfAbsent(
              adapterLabel,
              ignored ->
                  meterRegistry.gauge(
                      "dblog.runtime.source_log.reconnecting",
                      Tags.of("adapter", adapterLabel),
                      new AtomicInteger(0)));
    }
  }

  @FunctionalInterface
  public interface FailureClassifier {
    RuntimeFailureDisposition classify(Throwable failure);
  }

  public interface RetryObserver {
    void retrying(Throwable failure);

    void recovered();

    void failed(Throwable failure);

    static RetryObserver noop() {
      return new RetryObserver() {
        @Override
        public void retrying(Throwable failure) {}

        @Override
        public void recovered() {}

        @Override
        public void failed(Throwable failure) {}
      };
    }
  }

  @FunctionalInterface
  public interface RuntimeHandleOpener<H> {
    H open() throws SQLException;
  }

  @FunctionalInterface
  public interface SqlHandleWork<H, T> {
    T execute(H handle) throws SQLException;
  }

  @FunctionalInterface
  public interface Sleeper {
    void sleep(Duration duration) throws InterruptedException;

    static Sleeper threadSleep() {
      return duration -> Thread.sleep(duration.toMillis());
    }
  }

  private static Duration requirePositive(Duration value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isZero() || value.isNegative()) {
      throw new IllegalArgumentException(name + " must be > 0");
    }
    return value;
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }
}
