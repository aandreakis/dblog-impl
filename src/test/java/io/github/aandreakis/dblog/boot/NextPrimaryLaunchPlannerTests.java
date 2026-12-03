package io.github.aandreakis.dblog.boot;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.config.DbLogProperties;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class NextPrimaryLaunchPlannerTests {
  @Test
  void runtimePlanWiresDefaultAndConfiguredTransactionWaitTimeout() {
    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();

    DbLogProperties defaultProperties = validPostgresProperties();
    NextPrimaryApplication.RuntimeLaunchPlan defaultPlan =
        planner.runtimePlan(defaultProperties, "postgres");
    assertThat(defaultPlan.transactionWaitTimeout())
        .isEqualTo(DbLogProperties.Runtime.DEFAULT_TRANSACTION_WAIT_TIMEOUT)
        .isEqualTo(Duration.ofSeconds(30));

    DbLogProperties customProperties = validPostgresProperties();
    customProperties.getRuntime().setTransactionWaitTimeout(Duration.ofSeconds(90));
    customProperties.getRuntime().setMaxWindowDuration(Duration.ofMinutes(7));
    customProperties.getRuntime().setMaxConsecutiveWindowTimeouts(3);
    NextPrimaryApplication.RuntimeLaunchPlan customPlan =
        planner.runtimePlan(customProperties, "postgres");
    assertThat(customPlan.transactionWaitTimeout()).isEqualTo(Duration.ofSeconds(90));
    assertThat(customPlan.maxWindowDuration()).isEqualTo(Duration.ofMinutes(7));
    assertThat(customPlan.maxConsecutiveWindowTimeouts()).isEqualTo(3);

    assertThat(defaultPlan.maxWindowDuration())
        .isEqualTo(DbLogProperties.Runtime.DEFAULT_MAX_WINDOW_DURATION)
        .isEqualTo(Duration.ofMinutes(5));
    assertThat(defaultPlan.maxConsecutiveWindowTimeouts())
        .isEqualTo(DbLogProperties.Runtime.DEFAULT_MAX_CONSECUTIVE_WINDOW_TIMEOUTS)
        .isEqualTo(5);
  }

  @Test
  void runtimePlanRejectsNonPositiveTransactionWaitTimeout() {
    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();

    DbLogProperties zeroProperties = validPostgresProperties();
    zeroProperties.getRuntime().setTransactionWaitTimeout(Duration.ZERO);
    assertThatThrownBy(() -> planner.runtimePlan(zeroProperties, "postgres"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("dblog.runtime.transaction-wait-timeout must be > 0");

    DbLogProperties negativeProperties = validPostgresProperties();
    negativeProperties.getRuntime().setTransactionWaitTimeout(Duration.ofSeconds(-5));
    assertThatThrownBy(() -> planner.runtimePlan(negativeProperties, "postgres"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("dblog.runtime.transaction-wait-timeout must be > 0");
  }

  @Test
  void runtimePlanCopiesMysqlHostnameAndPortIntoSourceOptions() {
    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(Path.of("runtime-state"));
    properties.getSource().setAdapter("mysql");
    properties.getSource().setId("source-mysql");
    properties.getSource().setTables(List.of("appdb.widgets"));
    properties.getSource().getMysql().setJdbcUrl("jdbc:mysql://localhost:3306/appdb");
    properties.getSource().getMysql().setUsername("dblog");
    properties.getSource().getMysql().setPassword("dblog");
    properties.getSource().getMysql().setHostname("binlog-tunnel.internal");
    properties.getSource().getMysql().setPort(23306);

    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "mysql");

    assertThat(plan.sourceConfig().options())
        .containsEntry("mysql.hostname", "binlog-tunnel.internal")
        .containsEntry("mysql.port", "23306");
  }

  @Test
  void runtimePlanWiresCheckpointPolicyAndHeartbeatInterval() {
    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();
    DbLogProperties properties = validPostgresProperties();
    properties.getCheckpoint().setMaxEvents(25);
    properties.getCheckpoint().setMaxInterval(Duration.ofSeconds(12));
    properties.getHeartbeat().setInterval(Duration.ofSeconds(17));

    NextPrimaryApplication.RuntimeLaunchPlan plan = planner.runtimePlan(properties, "postgres");

    assertThat(plan.checkpointFlushPolicy().maxBufferedEvents()).isEqualTo(25);
    assertThat(plan.checkpointFlushPolicy().maxBufferedTime()).isEqualTo(Duration.ofSeconds(12));
    assertThat(plan.heartbeatInterval()).isEqualTo(Duration.ofSeconds(17));
  }

  @Test
  void runtimePlanRejectsControlPlanePortAbove65535AndInvalidMysqlServerId() {
    NextPrimaryLaunchPlanner planner = new NextPrimaryLaunchPlanner();

    DbLogProperties badPort = validPostgresProperties();
    badPort.getControlPlane().setPort(65536);
    assertThatThrownBy(() -> planner.runtimePlan(badPort, "postgres"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("dblog.control-plane.port")
        .hasMessageContaining("65535");

    DbLogProperties nullServerId = new DbLogProperties();
    nullServerId.setBootMode(DbLogProperties.BootMode.RUNTIME);
    nullServerId.getRuntime().setStatePath(Path.of("runtime-state"));
    nullServerId.getSource().setAdapter("mysql");
    nullServerId.getSource().setId("source-mysql");
    nullServerId.getSource().setTables(List.of("appdb.widgets"));
    nullServerId.getSource().getMysql().setJdbcUrl("jdbc:mysql://localhost:3306/appdb");
    nullServerId.getSource().getMysql().setUsername("dblog");
    nullServerId.getSource().getMysql().setServerId(null);
    assertThatThrownBy(() -> planner.runtimePlan(nullServerId, "mysql"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("dblog.source.mysql.server-id");

    nullServerId.getSource().getMysql().setServerId(0L);
    assertThatThrownBy(() -> planner.runtimePlan(nullServerId, "mysql"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("dblog.source.mysql.server-id");
  }

  private static DbLogProperties validPostgresProperties() {
    DbLogProperties properties = new DbLogProperties();
    properties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    properties.getRuntime().setStatePath(Path.of("runtime-state"));
    properties.getSource().setAdapter("postgres");
    properties.getSource().setId("source-pg");
    properties.getSource().setTables(List.of("public.widgets"));
    properties.getSource().getPostgres().setJdbcUrl("jdbc:postgresql://localhost:5432/appdb");
    properties.getSource().getPostgres().setUsername("dblog");
    properties.getSource().getPostgres().setPassword("dblog");
    return properties;
  }
}
