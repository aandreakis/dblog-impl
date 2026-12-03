package io.github.aandreakis.dblog.runtime.bootstrap;

import io.github.aandreakis.dblog.config.DbLogProperties;
import io.github.aandreakis.dblog.core.checkpoint.CheckpointFlushPolicy;
import java.time.Duration;
import java.util.Objects;
import org.springframework.core.env.Environment;

/** Shared runtime-tuning helpers for the shipped runtime/bootstrap surface. */
public final class RuntimeTuningSupport {
  /**
   * Default idle wait timeout for the next committed source transaction inside an open watermark
   * window. Sized generously enough to tolerate realistic large-transaction decode pauses and
   * uncaptured-schema binlog skips without crashing, while remaining operator-tunable via
   * {@code dblog.runtime.transaction-wait-timeout}.
   */
  public static final Duration DEFAULT_TRANSACTION_WAIT_TIMEOUT =
      DbLogProperties.Runtime.DEFAULT_TRANSACTION_WAIT_TIMEOUT;
  public static final Duration DEFAULT_MAX_WINDOW_DURATION =
      DbLogProperties.Runtime.DEFAULT_MAX_WINDOW_DURATION;
  public static final int DEFAULT_MAX_CONSECUTIVE_WINDOW_TIMEOUTS =
      DbLogProperties.Runtime.DEFAULT_MAX_CONSECUTIVE_WINDOW_TIMEOUTS;

  private RuntimeTuningSupport() {}

  public static int chunkSize(DbLogProperties properties) {
    Objects.requireNonNull(properties, "properties");
    int chunkSize = properties.getChunk().getSize();
    if (chunkSize <= 0) {
      throw new IllegalArgumentException("Configured chunk size must be > 0");
    }
    return chunkSize;
  }

  public static CheckpointFlushPolicy checkpointFlushPolicy(DbLogProperties properties) {
    int maxEvents = Objects.requireNonNull(properties, "properties").getCheckpoint().getMaxEvents();
    Duration maxTime = properties.getCheckpoint().getMaxInterval();
    return new CheckpointFlushPolicy(maxEvents, maxTime);
  }

  public static Duration heartbeatInterval(DbLogProperties properties) {
    Objects.requireNonNull(properties, "properties");
    Duration interval = properties.getHeartbeat().getInterval();
    if (interval == null || interval.isZero() || interval.isNegative()) {
      throw new IllegalArgumentException("Configured heartbeat interval must be > 0");
    }
    return interval;
  }

  public static Duration transactionWaitTimeout(DbLogProperties properties) {
    Objects.requireNonNull(properties, "properties");
    Duration timeout = properties.getRuntime().getTransactionWaitTimeout();
    if (timeout == null || timeout.isZero() || timeout.isNegative()) {
      throw new IllegalArgumentException(
          "Configured dblog.runtime.transaction-wait-timeout must be > 0");
    }
    return timeout;
  }

  public static Duration maxWindowDuration(DbLogProperties properties) {
    Objects.requireNonNull(properties, "properties");
    Duration waitTimeout = transactionWaitTimeout(properties);
    Duration maxWindowDuration = properties.getRuntime().getMaxWindowDuration();
    if (maxWindowDuration == null
        || maxWindowDuration.isZero()
        || maxWindowDuration.isNegative()) {
      throw new IllegalArgumentException(
          "Configured dblog.runtime.max-window-duration must be > 0");
    }
    if (maxWindowDuration.compareTo(waitTimeout) < 0) {
      throw new IllegalArgumentException(
          "Configured dblog.runtime.max-window-duration ("
              + maxWindowDuration
              + ") must be >= dblog.runtime.transaction-wait-timeout ("
              + waitTimeout
              + ")");
    }
    return maxWindowDuration;
  }

  public static int maxConsecutiveWindowTimeouts(DbLogProperties properties) {
    Objects.requireNonNull(properties, "properties");
    int maxTimeouts = properties.getRuntime().getMaxConsecutiveWindowTimeouts();
    if (maxTimeouts < 0) {
      throw new IllegalArgumentException(
          "Configured dblog.runtime.max-consecutive-window-timeouts must be >= 0");
    }
    return maxTimeouts;
  }

  public static int chunkSize(Environment environment) {
    Objects.requireNonNull(environment, "environment");
    Integer chunkSize = environment.getProperty("dblog.chunk.size", Integer.class, 100);
    if (chunkSize == null || chunkSize <= 0) {
      throw new IllegalArgumentException("Configured chunk size must be > 0");
    }
    return chunkSize;
  }

  public static CheckpointFlushPolicy checkpointFlushPolicy(Environment environment) {
    Integer maxEvents =
        Objects.requireNonNull(environment, "environment")
            .getProperty(
                "dblog.checkpoint.max-events",
                Integer.class,
                CheckpointFlushPolicy.DEFAULT_MAX_BUFFERED_EVENTS);
    Duration maxTime =
        environment.getProperty(
            "dblog.checkpoint.max-interval",
            Duration.class,
            CheckpointFlushPolicy.DEFAULT_MAX_BUFFERED_TIME);
    return new CheckpointFlushPolicy(maxEvents, maxTime);
  }

  public static Duration heartbeatInterval(Environment environment) {
    Objects.requireNonNull(environment, "environment");
    Duration interval =
        environment.getProperty(
            "dblog.heartbeat.interval",
            Duration.class,
            Duration.ofSeconds(5));
    if (interval == null || interval.isZero() || interval.isNegative()) {
      throw new IllegalArgumentException("Configured heartbeat interval must be > 0");
    }
    return interval;
  }

  public static Duration transactionWaitTimeout(Environment environment) {
    Objects.requireNonNull(environment, "environment");
    Duration timeout =
        environment.getProperty(
            "dblog.runtime.transaction-wait-timeout",
            Duration.class,
            DEFAULT_TRANSACTION_WAIT_TIMEOUT);
    if (timeout == null || timeout.isZero() || timeout.isNegative()) {
      throw new IllegalArgumentException(
          "Configured dblog.runtime.transaction-wait-timeout must be > 0");
    }
    return timeout;
  }

  public static Duration maxWindowDuration(Environment environment) {
    Objects.requireNonNull(environment, "environment");
    Duration waitTimeout = transactionWaitTimeout(environment);
    Duration maxWindowDuration =
        environment.getProperty(
            "dblog.runtime.max-window-duration", Duration.class, DEFAULT_MAX_WINDOW_DURATION);
    if (maxWindowDuration == null
        || maxWindowDuration.isZero()
        || maxWindowDuration.isNegative()) {
      throw new IllegalArgumentException(
          "Configured dblog.runtime.max-window-duration must be > 0");
    }
    if (maxWindowDuration.compareTo(waitTimeout) < 0) {
      throw new IllegalArgumentException(
          "Configured dblog.runtime.max-window-duration ("
              + maxWindowDuration
              + ") must be >= dblog.runtime.transaction-wait-timeout ("
              + waitTimeout
              + ")");
    }
    return maxWindowDuration;
  }

  public static int maxConsecutiveWindowTimeouts(Environment environment) {
    Objects.requireNonNull(environment, "environment");
    Integer maxTimeouts =
        environment.getProperty(
            "dblog.runtime.max-consecutive-window-timeouts",
            Integer.class,
            DEFAULT_MAX_CONSECUTIVE_WINDOW_TIMEOUTS);
    if (maxTimeouts == null || maxTimeouts < 0) {
      throw new IllegalArgumentException(
          "Configured dblog.runtime.max-consecutive-window-timeouts must be >= 0");
    }
    return maxTimeouts;
  }

  static Duration defaultMaxWindowDurationFor(Duration transactionWaitTimeout) {
    Objects.requireNonNull(transactionWaitTimeout, "transactionWaitTimeout");
    return DEFAULT_MAX_WINDOW_DURATION.compareTo(transactionWaitTimeout) >= 0
        ? DEFAULT_MAX_WINDOW_DURATION
        : transactionWaitTimeout;
  }
}
