package io.github.aandreakis.dblog.runtime.host;

import io.github.aandreakis.dblog.adapter.api.ProtocolDriftException;
import io.github.aandreakis.dblog.adapter.api.UnsupportedSourceStateException;
import io.github.aandreakis.dblog.core.checkpoint.CheckpointAdvanceException;
import io.github.aandreakis.dblog.core.reconcile.MetadataCorruptionException;
import io.github.aandreakis.dblog.core.schema.SchemaCompatibilityException;
import io.github.aandreakis.dblog.sink.jdbc.TargetApplyContractException;
import java.net.ConnectException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.Set;

/** Classifies runtime failures into retryable availability issues or hard contract breaches. */
public final class RuntimeFailureClassifier {
  private RuntimeFailureClassifier() {}

  public static RuntimeFailureDisposition classifySource(Throwable failure) {
    return classify(failure);
  }

  public static RuntimeFailureDisposition classifySink(Throwable failure) {
    return classify(failure);
  }

  private static RuntimeFailureDisposition classify(Throwable failure) {
    if (failure == null) {
      return RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH;
    }
    boolean availabilityObserved = false;
    ArrayDeque<Throwable> pending = new ArrayDeque<>();
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    pending.add(failure);
    while (!pending.isEmpty()) {
      Throwable current = pending.removeFirst();
      if (!visited.add(current)) {
        continue;
      }
      if (isHardContractException(current)) {
        return RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH;
      }
      if (current instanceof SQLException sqlException) {
        SqlFailureSignal signal = classifySingleSql(sqlException);
        if (signal == SqlFailureSignal.HARD_CONTRACT) {
          return RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH;
        }
        if (signal == SqlFailureSignal.AVAILABILITY) {
          availabilityObserved = true;
        }
        if (sqlException.getNextException() != null) {
          pending.add(sqlException.getNextException());
        }
      } else if (isRetryableNetworkException(current)) {
        availabilityObserved = true;
      }
      if (current.getCause() != null) {
        pending.add(current.getCause());
      }
    }
    return availabilityObserved
        ? RuntimeFailureDisposition.RETRYABLE_AVAILABILITY
        : RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH;
  }

  private static boolean isHardContractException(Throwable failure) {
    return failure instanceof ProtocolDriftException
        || failure instanceof MetadataCorruptionException
        || failure instanceof UnsupportedSourceStateException
        || failure instanceof SchemaCompatibilityException
        || failure instanceof CheckpointAdvanceException
        || failure instanceof TargetApplyContractException
        || failure instanceof IllegalArgumentException;
  }

  private static boolean isRetryableNetworkException(Throwable failure) {
    return failure instanceof ConnectException
        || failure instanceof UnknownHostException
        || failure instanceof SocketTimeoutException
        || failure instanceof SocketException;
  }

  private static SqlFailureSignal classifySingleSql(SQLException sql) {
    String sqlState = sql.getSQLState();
    if (sqlState != null) {
      String normalizedSqlState = sqlState.trim().toUpperCase(Locale.ROOT);
      if (normalizedSqlState.startsWith("28")
          || normalizedSqlState.startsWith("3D")
          || normalizedSqlState.startsWith("3F")
          || normalizedSqlState.startsWith("42")) {
        return SqlFailureSignal.HARD_CONTRACT;
      }
      if (isRetryableSqlState(normalizedSqlState)) {
        return SqlFailureSignal.AVAILABILITY;
      }
    }

    String message = flattenedMessage(sql);
    if (containsAny(
        message,
        "access denied",
        "permission denied",
        "authentication failed",
        "password authentication failed",
        "not authorized",
        "must not be blank")) {
      return SqlFailureSignal.HARD_CONTRACT;
    }
    if (containsAny(
        message,
        "unknown database",
        "unknown table",
        "doesn't exist",
        "does not exist",
        "publication is missing",
        "logical slot is missing")) {
      return SqlFailureSignal.HARD_CONTRACT;
    }
    if (sql instanceof SQLTransientException) {
      return SqlFailureSignal.AVAILABILITY;
    }
    if (containsAny(
        message,
        "communications link failure",
        "communication failure",
        "connection refused",
        "connection reset",
        "connection timed out",
        "could not connect",
        "the connection attempt failed",
        "server closed the connection unexpectedly",
        "connection is closed",
        "unavailable",
        "broken pipe",
        "temporarily unavailable")) {
      return SqlFailureSignal.AVAILABILITY;
    }

    return SqlFailureSignal.UNKNOWN;
  }

  private static boolean isRetryableSqlState(String sqlState) {
    return sqlState.startsWith("08")
        || "57P01".equals(sqlState)
        || "57P02".equals(sqlState)
        || "57P03".equals(sqlState)
        || "53300".equals(sqlState)
        || "40001".equals(sqlState)
        || "40P01".equals(sqlState);
  }

  private static String flattenedMessage(Throwable failure) {
    StringBuilder builder = new StringBuilder();
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    Throwable current = failure;
    while (current != null && visited.add(current)) {
      if (current.getMessage() != null) {
        if (!builder.isEmpty()) {
          builder.append(' ');
        }
        builder.append(current.getMessage());
      }
      current = current.getCause();
    }
    return builder.toString().toLowerCase(Locale.ROOT);
  }

  private static boolean containsAny(String message, String... needles) {
    for (String needle : needles) {
      if (message.contains(needle)) {
        return true;
      }
    }
    return false;
  }

  private enum SqlFailureSignal {
    HARD_CONTRACT,
    AVAILABILITY,
    UNKNOWN
  }
}
