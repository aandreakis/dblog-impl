package io.github.aandreakis.dblog.runtime.host;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.ProtocolDriftException;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.sink.jdbc.TargetApplyContractException;
import io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailure;
import io.github.aandreakis.dblog.sink.jdbc.TargetApplyFailureType;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import org.junit.jupiter.api.Test;

class RuntimeFailureClassifierTests {
  @Test
  void classifiesSqlAuthenticationStateAsHardContractBreachEvenWhenConnectionException() {
    RuntimeException failure =
        new RuntimeException(
            "target apply failed",
            new SQLNonTransientConnectionException("Access denied for user dblog", "28000"));

    assertThat(RuntimeFailureClassifier.classifySink(failure))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesMissingDatabaseStateAsHardContractBreachEvenWhenConnectionException() {
    RuntimeException failure =
        new RuntimeException(
            "source reconnect failed",
            new SQLNonTransientConnectionException("database appdb does not exist", "3D000"));

    assertThat(RuntimeFailureClassifier.classifySource(failure))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesSqlConnectionAvailabilityStateAsRetryable() {
    RuntimeException failure =
        new RuntimeException(
            "source read failed",
            new SQLTransientConnectionException("connection refused", "08001"));

    assertThat(RuntimeFailureClassifier.classifySource(failure))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
  }

  @Test
  void classifiesTransientConnectionExceptionWithoutSqlStateAsRetryable() {
    SQLTransientConnectionException failure =
        new SQLTransientConnectionException("MySQL binlog stream disconnected unexpectedly");

    assertThat(RuntimeFailureClassifier.classifySource(failure))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
  }

  @Test
  void classifiesHardSqlMessageAsHardEvenWhenTransientConnectionException() {
    SQLTransientConnectionException failure =
        new SQLTransientConnectionException("Access denied for user dblog");

    assertThat(RuntimeFailureClassifier.classifySource(failure))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesPlainNetworkFailuresAsRetryableAvailability() {
    RuntimeException failure =
        new RuntimeException("source read failed", new ConnectException("connection refused"));

    assertThat(RuntimeFailureClassifier.classifySource(failure))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
  }

  @Test
  void classifiesBatchUpdateNextExceptionHardSqlStateAsHardContractBreach() {
    BatchUpdateException batch = new BatchUpdateException("batch failed", null, new int[0]);
    batch.setNextException(new SQLException("target table does not exist", "42P01"));

    assertThat(RuntimeFailureClassifier.classifySink(new RuntimeException("sink failed", batch)))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesBatchUpdateNextExceptionAvailabilitySqlStateAsRetryable() {
    BatchUpdateException batch = new BatchUpdateException("batch failed", null, new int[0]);
    batch.setNextException(new SQLTransientConnectionException("connection reset", "08006"));

    assertThat(RuntimeFailureClassifier.classifySink(new RuntimeException("sink failed", batch)))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
  }

  @Test
  void classifiesBatchUpdateHardSqlStateAsHardEvenWhenLaterNextExceptionIsAvailability() {
    BatchUpdateException batch =
        new BatchUpdateException("target table does not exist", "42P01", new int[0]);
    batch.setNextException(new SQLTransientConnectionException("connection reset", "08006"));

    assertThat(RuntimeFailureClassifier.classifySink(new RuntimeException("sink failed", batch)))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesSqlCauseHardSqlStateAsHardEvenWhenOuterSqlStateIsAvailability() {
    SQLException availabilityWrapper =
        new SQLTransientConnectionException(
            "connection reset",
            "08006",
            new SQLException("target table does not exist", "42P01"));

    assertThat(
            RuntimeFailureClassifier.classifySink(
                new RuntimeException("sink failed", availabilityWrapper)))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesTargetApplyContractExceptionAsHardEvenWhenCauseLooksRetryable() {
    TargetApplyContractException contractFailure =
        new TargetApplyContractException(
            targetApplyFailure(),
            "Target apply contract failed",
            new SQLTransientConnectionException("connection reset", "08006"));

    assertThat(RuntimeFailureClassifier.classifySink(contractFailure))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesWrappedHardSqlStatesAsHardContractBreaches() {
    assertThat(
            RuntimeFailureClassifier.classifySink(
                new RuntimeException("target apply failed", new SQLException("missing table", "42P01"))))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
    assertThat(
            RuntimeFailureClassifier.classifySink(
                new RuntimeException("target apply failed", new SQLException("missing schema", "3F000"))))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
    assertThat(
            RuntimeFailureClassifier.classifySink(
                new RuntimeException("target apply failed", new SQLException("access denied", "28000"))))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void classifiesWrappedAvailabilitySqlStateAsRetryable() {
    RuntimeException failure =
        new RuntimeException(
            "target apply failed",
            new SQLTransientConnectionException("connection reset", "08006"));

    assertThat(RuntimeFailureClassifier.classifySink(failure))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
  }

  @Test
  void classifiesPostgresRestartShutdownConnectionLimitAndDeadlockSqlStatesAsRetryable() {
    List<SQLException> transientFailures =
        List.of(
            new SQLException("FATAL: terminating connection due to administrator command", "57P01"),
            new SQLException("FATAL: terminating connection due to crash shutdown", "57P02"),
            new SQLException("FATAL: the database system is starting up", "57P03"),
            new SQLException("FATAL: sorry, too many clients already", "53300"),
            new SQLException("ERROR: deadlock detected", "40P01"),
            new SQLException("ERROR: could not serialize access due to concurrent update", "40001"),
            new SQLTransactionRollbackException("Deadlock found when trying to get lock"));

    for (SQLException failure : transientFailures) {
      assertThat(RuntimeFailureClassifier.classifySource(failure))
          .as("source disposition for SQLState=%s msg=%s", failure.getSQLState(), failure.getMessage())
          .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
      assertThat(RuntimeFailureClassifier.classifySink(failure))
          .as("sink disposition for SQLState=%s msg=%s", failure.getSQLState(), failure.getMessage())
          .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);
    }
  }

  @Test
  void hardContractSqlStateStillWinsWhenChainedWithTransientRestartSqlState() {
    SQLException outer =
        new SQLException(
            "FATAL: terminating connection due to administrator command",
            "57P01",
            new SQLException("permission denied for relation widgets", "42501"));

    assertThat(RuntimeFailureClassifier.classifySource(outer))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void traversesNonSqlIntermediariesInsideSqlExceptionCauseChains() {
    SQLException wrappedUnknownHost =
        new SQLException(
            "reopen failed",
            new RuntimeException("connect failed", new UnknownHostException("db.internal")));
    assertThat(RuntimeFailureClassifier.classifySource(wrappedUnknownHost))
        .as("SQLException -> RuntimeException -> UnknownHostException must be retryable")
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);

    SQLException wrappedSocketTimeout =
        new SQLException("reopen failed", new SocketTimeoutException("read timed out"));
    assertThat(RuntimeFailureClassifier.classifySource(wrappedSocketTimeout))
        .as("SQLException -> SocketTimeoutException must be retryable")
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);

    SQLException wrappedHardSqlStateThroughRuntime =
        new SQLException(
            "restart",
            "57P01",
            new IllegalStateException("wrapper", new SQLException("forbidden", "42501")));
    assertThat(RuntimeFailureClassifier.classifySource(wrappedHardSqlStateThroughRuntime))
        .as("hard SQLState behind non-SQL intermediary must still win over retryable outer SQLState")
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);

    SQLException wrappedProtocolDrift =
        new SQLException(
            "connection reset", "08006", new ProtocolDriftException("unexpected wire frame"));
    assertThat(RuntimeFailureClassifier.classifySource(wrappedProtocolDrift))
        .as("ProtocolDriftException inside retryable SQLException must fail hard")
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);

    SQLException interruptedWithSuppressedRetryable =
        new SQLException("interrupted while waiting to retry", new InterruptedException());
    interruptedWithSuppressedRetryable.addSuppressed(
        new SQLException("connection reset", "08006"));
    assertThat(RuntimeFailureClassifier.classifySource(interruptedWithSuppressedRetryable))
        .as("suppressed retryable exception on interrupt must not override hard classification")
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  private static TargetApplyFailure targetApplyFailure() {
    return new TargetApplyFailure(
        TargetApplyFailureType.TARGET_TABLE_MISSING,
        new TableId("sourceA", "appdb", "widgets"),
        new TableId("targetA", "public", "widgets"),
        null,
        List.of(),
        List.of(),
        null,
        null,
        null,
        null,
        null,
        "ALIGN_TARGET_TABLE");
  }
}
