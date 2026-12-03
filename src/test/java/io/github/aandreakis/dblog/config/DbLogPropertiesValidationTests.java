package io.github.aandreakis.dblog.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class DbLogPropertiesValidationTests {
  private final ApplicationContextRunner contextRunner =
      new ApplicationContextRunner().withUserConfiguration(PropertiesConfiguration.class);

  @Test
  void failsBindingWhenTargetTableMappingIsMissingSourceSchema() {
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=scenario",
            "dblog.target.enabled=true",
            "dblog.target.dialect=POSTGRES",
            "dblog.target.jdbc-url=jdbc:postgresql://target:5432/targetdb",
            "dblog.target.username=target-user",
            "dblog.target.table-mappings[0].source-table=widgets")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining("sourceSchema")
                  .hasStackTraceContaining("must not be blank");
            });
  }

  @Test
  void failsBindingWhenTargetTableMappingIsMissingSourceTable() {
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=scenario",
            "dblog.target.enabled=true",
            "dblog.target.dialect=POSTGRES",
            "dblog.target.jdbc-url=jdbc:postgresql://target:5432/targetdb",
            "dblog.target.username=target-user",
            "dblog.target.table-mappings[0].source-schema=public",
            "dblog.target.table-mappings[0].source-table= ")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining("sourceTable")
                  .hasStackTraceContaining("must not be blank");
            });
  }

  @Test
  void failsBindingWhenRuntimeModeHasNoExplicitOutputSink() {
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=runtime",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.source.adapter=mysql",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=app.widgets",
            "dblog.source.mysql.jdbc-url=jdbc:mysql://localhost:3306/app",
            "dblog.source.mysql.username=dblog")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining("At least one explicit output sink must be configured")
                  .hasStackTraceContaining("dblog.sink.noop.enabled=true");
            });
  }

  @Test
  void failsBindingWhenRuntimeTransactionWaitTimeoutIsZeroOrNegativeInRuntimeMode() {
    for (String invalidTimeout : new String[] {"0s", "-5s"}) {
      contextRunner
          .withPropertyValues(
              "dblog.boot-mode=runtime",
              "dblog.runtime.state-path=/tmp/runtime-state",
              "dblog.runtime.transaction-wait-timeout=" + invalidTimeout,
              "dblog.sink.noop.enabled=true",
              "dblog.source.adapter=mysql",
              "dblog.source.id=source-1",
              "dblog.source.tables[0]=app.widgets",
              "dblog.source.mysql.jdbc-url=jdbc:mysql://localhost:3306/app",
              "dblog.source.mysql.username=dblog")
          .run(
              context -> {
                assertThat(context)
                    .as("invalid timeout %s in runtime mode", invalidTimeout)
                    .hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("transactionWaitTimeout")
                    .hasStackTraceContaining("must be > 0");
              });
    }
  }

  @Test
  void failsBindingWhenRuntimeTransactionWaitTimeoutIsZeroOrNegativeInStartupCheckMode() {
    for (String invalidTimeout : new String[] {"0s", "-5s"}) {
      contextRunner
          .withPropertyValues(
              "dblog.boot-mode=startup-check",
              "dblog.runtime.state-path=/tmp/runtime-state",
              "dblog.runtime.transaction-wait-timeout=" + invalidTimeout,
              "dblog.sink.noop.enabled=true",
              "dblog.source.adapter=postgres",
              "dblog.source.id=source-1",
              "dblog.source.tables[0]=public.widgets",
              "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
              "dblog.source.postgres.username=dblog")
          .run(
              context -> {
                assertThat(context)
                    .as("invalid timeout %s in startup-check mode", invalidTimeout)
                    .hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("transactionWaitTimeout")
                    .hasStackTraceContaining("must be > 0");
              });
    }
  }

  @Test
  void validatesRuntimeConfigurationWhenBootModeIsOmitted() {
    contextRunner.run(
        context -> {
          assertThat(context).hasFailed();
          assertThat(context.getStartupFailure())
              .hasStackTraceContaining("dblog.source.adapter")
              .hasStackTraceContaining("dblog.runtime.state-path");
        });
  }

  @Test
  void failsBindingWhenCheckpointMaxIntervalOrHeartbeatIntervalIsNotPositive() {
    for (String invalidDuration : new String[] {"0s", "-1s"}) {
      contextRunner
          .withPropertyValues(
              "dblog.boot-mode=runtime",
              "dblog.runtime.state-path=/tmp/runtime-state",
              "dblog.sink.noop.enabled=true",
              "dblog.checkpoint.max-interval=" + invalidDuration,
              "dblog.source.adapter=postgres",
              "dblog.source.id=source-1",
              "dblog.source.tables[0]=public.widgets",
              "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
              "dblog.source.postgres.username=dblog")
          .run(
              context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("dblog.checkpoint.max-interval must be > 0");
              });

      contextRunner
          .withPropertyValues(
              "dblog.boot-mode=runtime",
              "dblog.runtime.state-path=/tmp/runtime-state",
              "dblog.sink.noop.enabled=true",
              "dblog.heartbeat.interval=" + invalidDuration,
              "dblog.source.adapter=postgres",
              "dblog.source.id=source-1",
              "dblog.source.tables[0]=public.widgets",
              "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
              "dblog.source.postgres.username=dblog")
          .run(
              context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("dblog.heartbeat.interval must be > 0");
              });
    }
  }

  @Test
  void failsBindingWhenMysqlPortOrServerIdIsOutOfRange() {
    for (String invalidPort : new String[] {"0", "65536"}) {
      contextRunner
          .withPropertyValues(
              "dblog.boot-mode=runtime",
              "dblog.runtime.state-path=/tmp/runtime-state",
              "dblog.sink.noop.enabled=true",
              "dblog.source.adapter=mysql",
              "dblog.source.id=source-1",
              "dblog.source.tables[0]=app.widgets",
              "dblog.source.mysql.jdbc-url=jdbc:mysql://localhost:3306/app",
              "dblog.source.mysql.username=dblog",
              "dblog.source.mysql.port=" + invalidPort)
          .run(
              context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("dblog.source.mysql.port must be between 1 and 65535");
              });
    }

    for (String invalidServerId : new String[] {"0", "-7"}) {
      contextRunner
          .withPropertyValues(
              "dblog.boot-mode=runtime",
              "dblog.runtime.state-path=/tmp/runtime-state",
              "dblog.sink.noop.enabled=true",
              "dblog.source.adapter=mysql",
              "dblog.source.id=source-1",
              "dblog.source.tables[0]=app.widgets",
              "dblog.source.mysql.jdbc-url=jdbc:mysql://localhost:3306/app",
              "dblog.source.mysql.username=dblog",
              "dblog.source.mysql.server-id=" + invalidServerId)
          .run(
              context -> {
                assertThat(context)
                    .as("invalid mysql.server-id='%s'", invalidServerId)
                    .hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("dblog.source.mysql.server-id must be > 0");
              });
    }

    DbLogProperties nullServerIdProperties = new DbLogProperties();
    nullServerIdProperties.setBootMode(DbLogProperties.BootMode.RUNTIME);
    nullServerIdProperties.getRuntime().setStatePath(java.nio.file.Path.of("/tmp/runtime-state"));
    nullServerIdProperties.getSink().getNoop().setEnabled(true);
    nullServerIdProperties.getSource().setAdapter("mysql");
    nullServerIdProperties.getSource().setId("source-1");
    nullServerIdProperties.getSource().setTables(java.util.List.of("app.widgets"));
    nullServerIdProperties.getSource().getMysql().setJdbcUrl("jdbc:mysql://localhost:3306/app");
    nullServerIdProperties.getSource().getMysql().setUsername("dblog");
    nullServerIdProperties.getSource().getMysql().setServerId(null);
    try (jakarta.validation.ValidatorFactory factory =
        jakarta.validation.Validation.buildDefaultValidatorFactory()) {
      var violations = factory.getValidator().validate(nullServerIdProperties);
      assertThat(violations)
          .extracting(jakarta.validation.ConstraintViolation::getMessage)
          .anyMatch(msg -> msg.contains("dblog.source.mysql.server-id must be > 0"));
    }
  }

  @Test
  void failsBindingWhenControlPlanePortExceedsMaxTcpPort() {
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=runtime",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.sink.noop.enabled=true",
            "dblog.control-plane.enabled=true",
            "dblog.control-plane.port=65536",
            "dblog.source.adapter=postgres",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=public.widgets",
            "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
            "dblog.source.postgres.username=dblog")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining("port")
                  .hasStackTraceContaining("65535");
            });
  }

  @Test
  void validatesMaxWindowDurationAndMaxConsecutiveWindowTimeouts() {
    for (String invalidMaxWindow : new String[] {"0s", "-5s"}) {
      contextRunner
          .withPropertyValues(
              "dblog.boot-mode=runtime",
              "dblog.runtime.state-path=/tmp/runtime-state",
              "dblog.runtime.max-window-duration=" + invalidMaxWindow,
              "dblog.sink.noop.enabled=true",
              "dblog.source.adapter=postgres",
              "dblog.source.id=source-1",
              "dblog.source.tables[0]=public.widgets",
              "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
              "dblog.source.postgres.username=dblog")
          .run(
              context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("dblog.runtime.max-window-duration must be > 0");
              });
    }

    // max-window-duration < transaction-wait-timeout must fail validation.
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=runtime",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.runtime.transaction-wait-timeout=60s",
            "dblog.runtime.max-window-duration=30s",
            "dblog.sink.noop.enabled=true",
            "dblog.source.adapter=postgres",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=public.widgets",
            "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
            "dblog.source.postgres.username=dblog")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining(
                      "dblog.runtime.max-window-duration must be >= dblog.runtime.transaction-wait-timeout");
            });

    // max-consecutive-window-timeouts < 0 must fail validation.
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=runtime",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.runtime.max-consecutive-window-timeouts=-1",
            "dblog.sink.noop.enabled=true",
            "dblog.source.adapter=postgres",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=public.widgets",
            "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
            "dblog.source.postgres.username=dblog")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining("max-consecutive-window-timeouts");
            });

    // Equal max-window-duration and 0 max-consecutive-window-timeouts (disabled) are valid.
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=runtime",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.runtime.transaction-wait-timeout=45s",
            "dblog.runtime.max-window-duration=45s",
            "dblog.runtime.max-consecutive-window-timeouts=0",
            "dblog.sink.noop.enabled=true",
            "dblog.source.adapter=postgres",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=public.widgets",
            "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
            "dblog.source.postgres.username=dblog")
        .run(context -> assertThat(context).hasNotFailed());
  }

  @Test
  void derivesUnsetMaxWindowDurationFromALongerTransactionWaitTimeout() {
    // Raising only the wait timeout above the 5m default must not be refused: the unset
    // max-window-duration follows the wait timeout, as on the programmatic runtime paths.
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=runtime",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.runtime.transaction-wait-timeout=10m",
            "dblog.sink.noop.enabled=true",
            "dblog.source.adapter=postgres",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=public.widgets",
            "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
            "dblog.source.postgres.username=dblog")
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(context.getBean(DbLogProperties.class).getRuntime().getMaxWindowDuration())
                  .isEqualTo(Duration.ofMinutes(10));
            });

    // An explicit max-window-duration below the wait timeout is still rejected, even at the 5m
    // default value.
    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=runtime",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.runtime.transaction-wait-timeout=10m",
            "dblog.runtime.max-window-duration=5m",
            "dblog.sink.noop.enabled=true",
            "dblog.source.adapter=postgres",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=public.widgets",
            "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
            "dblog.source.postgres.username=dblog")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining(
                      "dblog.runtime.max-window-duration must be >= dblog.runtime.transaction-wait-timeout");
            });
  }

  @Test
  void rejectsNonPositiveAdapterAndTargetDurationsAndInvalidKeepAliveOrStatusInterval() {
    String[] mysqlDurationProps = {
      "dblog.source.mysql.connect-timeout",
      "dblog.source.mysql.heartbeat-interval",
      "dblog.source.mysql.keep-alive-interval",
      "dblog.source.mysql.net-write-timeout",
      "dblog.source.mysql.reconnect-backoff"
    };
    for (String prop : mysqlDurationProps) {
      for (String invalid : new String[] {"0s", "-1s"}) {
        contextRunner
            .withPropertyValues(
                "dblog.boot-mode=runtime",
                "dblog.runtime.state-path=/tmp/runtime-state",
                "dblog.sink.noop.enabled=true",
                "dblog.source.adapter=mysql",
                "dblog.source.id=source-1",
                "dblog.source.tables[0]=app.widgets",
                "dblog.source.mysql.jdbc-url=jdbc:mysql://localhost:3306/app",
                "dblog.source.mysql.username=dblog",
                prop + "=" + invalid)
            .run(
                context -> {
                  assertThat(context).as("%s=%s must fail validation", prop, invalid).hasFailed();
                  assertThat(context.getStartupFailure())
                      .hasStackTraceContaining(prop + " must be > 0");
                });
      }
    }

    // MySQL keep-alive-interval must be strictly greater than heartbeat-interval.
    for (String invalidKeepAlive : new String[] {"5s", "4s"}) {
      contextRunner
          .withPropertyValues(
              "dblog.boot-mode=startup-check",
              "dblog.runtime.state-path=/tmp/runtime-state",
              "dblog.sink.noop.enabled=true",
              "dblog.source.adapter=mysql",
              "dblog.source.id=source-1",
              "dblog.source.tables[0]=app.widgets",
              "dblog.source.mysql.jdbc-url=jdbc:mysql://localhost:3306/app",
              "dblog.source.mysql.username=dblog",
              "dblog.source.mysql.heartbeat-interval=5s",
              "dblog.source.mysql.keep-alive-interval=" + invalidKeepAlive)
          .run(
              context -> {
                assertThat(context)
                    .as("keep-alive-interval=%s <= heartbeat-interval=5s must fail", invalidKeepAlive)
                    .hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining(
                        "dblog.source.mysql.keep-alive-interval must be > dblog.source.mysql.heartbeat-interval");
              });
    }

    // PostgreSQL status-interval and reconnect-backoff must be positive, and status-interval <= Integer.MAX_VALUE ms.
    for (String prop :
        new String[] {
          "dblog.source.postgres.status-interval", "dblog.source.postgres.reconnect-backoff"
        }) {
      for (String invalid : new String[] {"0s", "-1s"}) {
        contextRunner
            .withPropertyValues(
                "dblog.boot-mode=runtime",
                "dblog.runtime.state-path=/tmp/runtime-state",
                "dblog.sink.noop.enabled=true",
                "dblog.source.adapter=postgres",
                "dblog.source.id=source-1",
                "dblog.source.tables[0]=public.widgets",
                "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
                "dblog.source.postgres.username=dblog",
                prop + "=" + invalid)
            .run(
                context -> {
                  assertThat(context).as("%s=%s must fail validation", prop, invalid).hasFailed();
                  assertThat(context.getStartupFailure())
                      .hasStackTraceContaining(prop + " must be > 0");
                });
      }
    }

    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=startup-check",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.sink.noop.enabled=true",
            "dblog.source.adapter=postgres",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=public.widgets",
            "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
            "dblog.source.postgres.username=dblog",
            "dblog.source.postgres.status-interval=2147483648ms")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining("dblog.source.postgres.status-interval must be <=");
            });

    contextRunner
        .withPropertyValues(
            "dblog.boot-mode=startup-check",
            "dblog.runtime.state-path=/tmp/runtime-state",
            "dblog.sink.noop.enabled=true",
            "dblog.source.adapter=postgres",
            "dblog.source.id=source-1",
            "dblog.source.tables[0]=public.widgets",
            "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
            "dblog.source.postgres.username=dblog",
            "dblog.source.postgres.status-interval=2147483647ms")
        .run(context -> assertThat(context).hasNotFailed());

    // Target connection-timeout and retry-backoff must be positive when target is enabled.
    for (String prop :
        new String[] {"dblog.target.connection-timeout", "dblog.target.retry-backoff"}) {
      for (String invalid : new String[] {"0s", "-2s"}) {
        contextRunner
            .withPropertyValues(
                "dblog.boot-mode=scenario",
                "dblog.target.enabled=true",
                "dblog.target.dialect=POSTGRES",
                "dblog.target.jdbc-url=jdbc:postgresql://target:5432/targetdb",
                "dblog.target.username=target-user",
                prop + "=" + invalid)
            .run(
                context -> {
                  assertThat(context).as("%s=%s must fail validation", prop, invalid).hasFailed();
                  assertThat(context.getStartupFailure())
                      .hasStackTraceContaining(prop + " must be > 0");
                });
      }
    }
  }

  @Test
  void failsBindingWhenControlPlaneAllowedHostsEntryIsMalformedInStartupCheckMode() {
    String[] base = {
      "dblog.boot-mode=startup-check",
      "dblog.runtime.state-path=/tmp/runtime-state",
      "dblog.sink.noop.enabled=true",
      "dblog.source.adapter=postgres",
      "dblog.source.id=source-1",
      "dblog.source.tables[0]=public.widgets",
      "dblog.source.postgres.jdbc-url=jdbc:postgresql://localhost:5432/app",
      "dblog.source.postgres.username=dblog",
      "dblog.control-plane.allow-non-loopback=true"
    };
    for (String invalid : new String[] {"evil.example/path", "proxy.example:99999", "a:b:c"}) {
      contextRunner
          .withPropertyValues(base)
          .withPropertyValues(
              "dblog.control-plane.enabled=true", "dblog.control-plane.allowed-hosts[0]=" + invalid)
          .run(
              context -> {
                assertThat(context).as("allowed-hosts=%s must fail validation", invalid).hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("dblog.control-plane.allowed-hosts entries must be");
              });
    }

    contextRunner
        .withPropertyValues(base)
        .withPropertyValues(
            "dblog.control-plane.enabled=true",
            "dblog.control-plane.allowed-hosts[0]=dblog",
            "dblog.control-plane.allowed-hosts[1]=Proxy.Example:8443")
        .run(context -> assertThat(context).hasNotFailed());

    // The server is not built when the control plane is disabled, so the entry is not checked.
    contextRunner
        .withPropertyValues(base)
        .withPropertyValues("dblog.control-plane.allowed-hosts[0]=evil.example/path")
        .run(context -> assertThat(context).hasNotFailed());
  }

  @Configuration(proxyBeanMethods = false)
  @EnableConfigurationProperties(DbLogProperties.class)
  static class PropertiesConfiguration {}
}
