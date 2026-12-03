package io.github.aandreakis.dblog.runtime.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.adapter.api.AdapterConnectionSupport;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RuntimeSqlSupportTests {
  @Test
  void configureRuntimeSqlConnectionSetsAutoCommitIsolationAndNetworkTimeout() throws Exception {
    Connection connection = mock(Connection.class);

    RuntimeSqlSupport.configureRuntimeSqlConnection(connection, Duration.ofSeconds(7));

    verify(connection).setAutoCommit(true);
    verify(connection).setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
    verify(connection).setNetworkTimeout(any(), eq(7_000));
  }

  @Test
  void defaultNetworkTimeoutIsThirtySeconds() throws Exception {
    Connection connection = mock(Connection.class);

    RuntimeSqlSupport.configureRuntimeSqlConnection(connection);

    verify(connection).setAutoCommit(true);
    verify(connection).setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
    verify(connection).setNetworkTimeout(any(), eq(30_000));
  }

  @Test
  void configureRuntimeSqlConnectionRejectsNonPositiveNetworkTimeout() {
    Connection connection = mock(Connection.class);

    assertThatThrownBy(
            () -> RuntimeSqlSupport.configureRuntimeSqlConnection(connection, Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("networkTimeout");
    assertThatThrownBy(
            () ->
                RuntimeSqlSupport.configureRuntimeSqlConnection(
                    connection, Duration.ofSeconds(-1)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("networkTimeout");
  }

  @Test
  void adapterConnectionSupportValidatesConfiguredNetworkTimeoutBeforeOpeningConnection() {
    RelationalSourceConfig invalidConfig =
        new RelationalSourceConfig(
            "sourceA",
            "jdbc:h2:mem:adapter_conn_invalid;DB_CLOSE_DELAY=-1",
            "sa",
            "",
            "appdb",
            List.of("public.widgets"),
            Map.of("sql.networkTimeout", "PT0S"),
            false);

    assertThatThrownBy(
            () -> AdapterConnectionSupport.openConfiguredSqlConnection(invalidConfig, "H2"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("sql.networkTimeout");
  }

  @Test
  void resolvesNetworkTimeoutFromSqlAndJdbcOptionsWithDefaultFallback() throws Exception {
    assertThat(RuntimeSqlSupport.resolveNetworkTimeout(null))
        .isEqualTo(Duration.ofSeconds(30));
    assertThat(RuntimeSqlSupport.resolveNetworkTimeout(Map.of()))
        .isEqualTo(Duration.ofSeconds(30));
    assertThat(RuntimeSqlSupport.resolveNetworkTimeout(Map.of("sql.networkTimeout", "PT45S")))
        .isEqualTo(Duration.ofSeconds(45));
    assertThat(RuntimeSqlSupport.resolveNetworkTimeout(Map.of("jdbc.networkTimeout", "PT90S")))
        .isEqualTo(Duration.ofSeconds(90));
    assertThat(
            RuntimeSqlSupport.resolveNetworkTimeout(
                Map.of("sql.networkTimeout", "PT45S", "jdbc.networkTimeout", "PT90S")))
        .isEqualTo(Duration.ofSeconds(45));
    assertThat(
            RuntimeSqlSupport.resolveNetworkTimeout(
                Map.of("sql.networkTimeout", "  ", "jdbc.networkTimeout", "PT60S")))
        .isEqualTo(Duration.ofSeconds(60));
    assertThatThrownBy(
            () -> RuntimeSqlSupport.resolveNetworkTimeout(Map.of("jdbc.networkTimeout", "bad")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("jdbc.networkTimeout");

    Connection sqlConn = mock(Connection.class);
    RelationalSourceConfig customConfig =
        new RelationalSourceConfig(
            "sourceA",
            "jdbc:postgresql://127.0.0.1:5432/appdb",
            "postgres",
            "secret",
            "appdb",
            List.of("public.widgets"),
            Map.of("jdbc.networkTimeout", "PT75S"),
            false);
    AdapterConnectionSupport.configureRuntimeSqlConnection(sqlConn, customConfig);
    verify(sqlConn).setNetworkTimeout(any(), eq(75_000));
  }

  @Test
  void requireRuntimeSqlConnectionAcceptsOpenAutoCommitReadCommittedConnection() throws Exception {
    Connection connection = mock(Connection.class);
    when(connection.isClosed()).thenReturn(false);
    when(connection.getAutoCommit()).thenReturn(true);
    when(connection.getTransactionIsolation()).thenReturn(Connection.TRANSACTION_READ_COMMITTED);

    assertThatCode(() -> RuntimeSqlSupport.requireRuntimeSqlConnection(connection, "postgres"))
        .doesNotThrowAnyException();
  }

  @Test
  void requireRuntimeSqlConnectionRejectsClosedConnection() throws Exception {
    Connection connection = mock(Connection.class);
    when(connection.isClosed()).thenReturn(true);

    assertThatThrownBy(() -> RuntimeSqlSupport.requireRuntimeSqlConnection(connection, "postgres"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("must be open");
  }

  @Test
  void requireRuntimeSqlConnectionRejectsManualCommitConnection() throws Exception {
    Connection connection = mock(Connection.class);
    when(connection.isClosed()).thenReturn(false);
    when(connection.getAutoCommit()).thenReturn(false);

    assertThatThrownBy(() -> RuntimeSqlSupport.requireRuntimeSqlConnection(connection, "postgres"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("auto-commit");
  }

  @Test
  void requireRuntimeSqlConnectionRejectsWrongIsolation() throws Exception {
    Connection connection = mock(Connection.class);
    when(connection.isClosed()).thenReturn(false);
    when(connection.getAutoCommit()).thenReturn(true);
    when(connection.getTransactionIsolation()).thenReturn(Connection.TRANSACTION_REPEATABLE_READ);

    assertThatThrownBy(() -> RuntimeSqlSupport.requireRuntimeSqlConnection(connection, "mysql"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("READ_COMMITTED")
        .hasMessageContaining("REPEATABLE_READ");
  }
}
