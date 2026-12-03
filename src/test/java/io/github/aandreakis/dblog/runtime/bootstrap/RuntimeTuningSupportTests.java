package io.github.aandreakis.dblog.runtime.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.config.DbLogProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.mock.env.MockEnvironment;

class RuntimeTuningSupportTests {
  @Test
  void unsetMaxWindowDurationKeepsTheFiveMinuteDefaultForShortWaitTimeouts() {
    DbLogProperties properties = new DbLogProperties();

    assertThat(RuntimeTuningSupport.maxWindowDuration(properties))
        .isEqualTo(DbLogProperties.Runtime.DEFAULT_MAX_WINDOW_DURATION);
    assertThat(RuntimeTuningSupport.maxWindowDuration(bootEnvironment()))
        .isEqualTo(DbLogProperties.Runtime.DEFAULT_MAX_WINDOW_DURATION);
  }

  @Test
  void unsetMaxWindowDurationIsDerivedFromALongerWaitTimeout() {
    DbLogProperties properties = new DbLogProperties();
    properties.getRuntime().setTransactionWaitTimeout(Duration.ofMinutes(10));

    assertThat(RuntimeTuningSupport.maxWindowDuration(properties))
        .isEqualTo(Duration.ofMinutes(10))
        .isEqualTo(RuntimeTuningSupport.defaultMaxWindowDurationFor(Duration.ofMinutes(10)));

    MockEnvironment environment =
        bootEnvironment().withProperty("dblog.runtime.transaction-wait-timeout", "10m");
    assertThat(RuntimeTuningSupport.maxWindowDuration(environment))
        .isEqualTo(Duration.ofMinutes(10));
  }

  @Test
  void explicitMaxWindowDurationBelowTheWaitTimeoutIsStillRejected() {
    DbLogProperties properties = new DbLogProperties();
    properties.getRuntime().setTransactionWaitTimeout(Duration.ofMinutes(10));
    properties.getRuntime().setMaxWindowDuration(Duration.ofMinutes(5));

    assertThatThrownBy(() -> RuntimeTuningSupport.maxWindowDuration(properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("max-window-duration (PT5M)")
        .hasMessageContaining("transaction-wait-timeout (PT10M)");

    MockEnvironment environment =
        bootEnvironment()
            .withProperty("dblog.runtime.transaction-wait-timeout", "10m")
            .withProperty("dblog.runtime.max-window-duration", "5m");
    assertThatThrownBy(() -> RuntimeTuningSupport.maxWindowDuration(environment))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must be >= dblog.runtime.transaction-wait-timeout");
  }

  @Test
  void explicitMaxWindowDurationAboveTheWaitTimeoutIsKept() {
    DbLogProperties properties = new DbLogProperties();
    properties.getRuntime().setTransactionWaitTimeout(Duration.ofMinutes(10));
    properties.getRuntime().setMaxWindowDuration(Duration.ofMinutes(20));

    assertThat(RuntimeTuningSupport.maxWindowDuration(properties))
        .isEqualTo(Duration.ofMinutes(20));
  }

  /** A mock environment with Spring Boot's conversions, so "10m" binds as a Duration. */
  private static MockEnvironment bootEnvironment() {
    MockEnvironment environment = new MockEnvironment();
    environment.setConversionService(new ApplicationConversionService());
    return environment;
  }
}
