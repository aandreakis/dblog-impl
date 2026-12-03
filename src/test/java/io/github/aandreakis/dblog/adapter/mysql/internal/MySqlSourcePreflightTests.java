package io.github.aandreakis.dblog.adapter.mysql.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MySqlSourcePreflightTests {
  private static final String UUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

  @Test
  void refusesBinlogTransactionCompression() {
    assertThatThrownBy(
            () ->
                capabilities(false)
                    .requireSupportedLogFeatures(
                        Map.of("binlog_transaction_compression", "ON")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("binlog_transaction_compression must be OFF")
        .hasMessageContaining("TRANSACTION_PAYLOAD");
  }

  @Test
  void refusesPartialJsonRowValueOptions() {
    assertThatThrownBy(
            () ->
                capabilities(false)
                    .requireSupportedLogFeatures(
                        Map.of("binlog_row_value_options", "partial_json")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("PARTIAL_JSON")
        .hasMessageContaining("partial_json");
  }

  @Test
  void refusesTaggedGtidsInExecutedOrPurgedSetWhenGtidModeIsOn() {
    assertThatThrownBy(
            () ->
                capabilities(true)
                    .requireSupportedLogFeatures(
                        Map.of("gtid_executed", UUID + ":1-21:rev:1", "gtid_purged", "")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("gtid_executed contains a tagged GTID")
        .hasMessageContaining("tagged GTIDs are not supported");
    assertThatThrownBy(
            () ->
                capabilities(true)
                    .requireSupportedLogFeatures(
                        Map.of(
                            "gtid_executed",
                            UUID + ":1-30",
                            "gtid_purged",
                            "aaaaaaaa-71ca-11e1-9e33-c80aa9429562:1-3,\n" + UUID + ":_t1:1-2")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("gtid_purged contains a tagged GTID");
  }

  @Test
  void acceptsSupportedSettingsAndToleratesVariablesTheServerDoesNotHave() {
    assertThatCode(() -> capabilities(true).requireSupportedLogFeatures(Map.of()))
        .doesNotThrowAnyException();
    assertThatCode(
            () ->
                capabilities(true)
                    .requireSupportedLogFeatures(
                        Map.of(
                            "binlog_transaction_compression", "OFF",
                            "binlog_row_value_options", "",
                            "gtid_executed", UUID + ":1-21,\naaaaaaaa-71ca-11e1-9e33-c80aa9429562:5:7-9",
                            "gtid_purged", "")))
        .doesNotThrowAnyException();
    // GTID mode off or permissive: an untagged set is still accepted.
    assertThatCode(
            () ->
                capabilities(false)
                    .requireSupportedLogFeatures(
                        Map.of("gtid_executed", UUID + ":1-21", "gtid_purged", UUID + ":1-3")))
        .doesNotThrowAnyException();
  }

  @Test
  void refusesTaggedGtidsWhenGtidModeIsOffOrPermissive() {
    // gtid_mode OFF, OFF_PERMISSIVE and ON_PERMISSIVE all read as GTID disabled, yet the start
    // position still takes a non-blank Executed_Gtid_Set, so the tag check runs in every mode.
    assertThatThrownBy(
            () ->
                capabilities(false)
                    .requireSupportedLogFeatures(Map.of("gtid_executed", UUID + ":1-5:rev:1")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("gtid_executed contains a tagged GTID");
    assertThatThrownBy(
            () ->
                capabilities(false)
                    .requireSupportedLogFeatures(
                        Map.of("gtid_executed", UUID + ":1-5", "gtid_purged", UUID + ":_t1:1-2")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("gtid_purged contains a tagged GTID");
  }

  @Test
  void detectsTagsOnlyAfterTheSourceUuid() {
    assertThat(MySqlServerCapabilities.containsTaggedGtid(null)).isFalse();
    assertThat(MySqlServerCapabilities.containsTaggedGtid("")).isFalse();
    assertThat(MySqlServerCapabilities.containsTaggedGtid(UUID + ":1-5:7")).isFalse();
    assertThat(MySqlServerCapabilities.containsTaggedGtid(UUID + ":1-5:Tag_9:3")).isTrue();
    assertThat(MySqlServerCapabilities.containsTaggedGtid(UUID + ":_x:1")).isTrue();
  }

  @Test
  void preflightReadsTheLogFeatureSettingsAndRefusesUnsupportedOnes() throws Exception {
    JdbcMySqlSourceSchemaInspector inspector = mock(JdbcMySqlSourceSchemaInspector.class);
    Connection connection = mock(Connection.class);
    Statement statement = mock(Statement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(inspector.readServerCapabilities(connection)).thenReturn(capabilities(true));
    when(connection.createStatement()).thenReturn(statement);
    when(statement.executeQuery(MySqlSql.logFeatureSettingsSql())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getString(1)).thenReturn("binlog_row_value_options", "gtid_executed");
    when(resultSet.getString(2)).thenReturn("", UUID + ":1-21:rev:1");
    RelationalSourceConfig config = mock(RelationalSourceConfig.class);
    MySqlSourcePreflight preflight = new MySqlSourcePreflight(inspector, ignored -> connection);

    assertThatThrownBy(() -> preflight.ensure(config, List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("tagged GTID");
  }

  private static MySqlServerCapabilities capabilities(boolean gtidEnabled) {
    return new MySqlServerCapabilities(true, "ROW", "FULL", gtidEnabled, 0, "FULL");
  }
}
