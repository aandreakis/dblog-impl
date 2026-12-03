package io.github.aandreakis.dblog.tap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class TapConfigTests {
  private final ApplicationContextRunner contextRunner =
      new ApplicationContextRunner().withUserConfiguration(TapPropertiesConfiguration.class);

  @Test
  void beanValidationRejectsNullZeroAndNegativeHeartbeatInterval() {
    try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
      Validator validator = factory.getValidator();

      TapConfig nullInterval = new TapConfig();
      nullInterval.setHeartbeatInterval(null);
      Set<ConstraintViolation<TapConfig>> nullViolations = validator.validate(nullInterval);
      assertThat(nullViolations).isNotEmpty();

      TapConfig zeroInterval = new TapConfig();
      zeroInterval.setHeartbeatInterval(Duration.ZERO);
      Set<ConstraintViolation<TapConfig>> zeroViolations = validator.validate(zeroInterval);
      assertThat(zeroViolations)
          .extracting(ConstraintViolation::getMessage)
          .anyMatch(msg -> msg.contains("heartbeat-interval must be > 0"));

      TapConfig negativeInterval = new TapConfig();
      negativeInterval.setHeartbeatInterval(Duration.ofSeconds(-5));
      Set<ConstraintViolation<TapConfig>> negativeViolations = validator.validate(negativeInterval);
      assertThat(negativeViolations)
          .extracting(ConstraintViolation::getMessage)
          .anyMatch(msg -> msg.contains("heartbeat-interval must be > 0"));

      TapConfig validInterval = new TapConfig();
      validInterval.setHeartbeatInterval(Duration.ofMillis(250));
      assertThat(validator.validate(validInterval)).isEmpty();
    }
  }

  @Test
  void springBootBindingRejectsZeroAndNegativeHeartbeatInterval() {
    for (String invalid : new String[] {"0s", "-5s"}) {
      contextRunner
          .withPropertyValues("dblog.tap.enabled=true", "dblog.tap.heartbeat-interval=" + invalid)
          .run(
              context -> {
                assertThat(context)
                    .as("invalid heartbeat-interval=%s must fail binding", invalid)
                    .hasFailed();
                assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("dblog.tap.heartbeat-interval must be > 0");
              });
    }

    contextRunner
        .withPropertyValues("dblog.tap.enabled=true", "dblog.tap.heartbeat-interval=500ms")
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(context.getBean(TapConfig.class).getHeartbeatInterval())
                  .isEqualTo(Duration.ofMillis(500));
            });
  }

  @Test
  void activeTapConstructorRejectsNullZeroAndNegativeHeartbeatInterval() {
    for (Duration invalid : new Duration[] {null, Duration.ZERO, Duration.ofMillis(-10)}) {
      TapConfig config = new TapConfig();
      config.setEnabled(true);
      config.setHeartbeatInterval(invalid);
      assertThatThrownBy(() -> new ActiveTap(config, "run-1", "src-1"))
          .as("ActiveTap must reject heartbeatInterval=%s", invalid)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("heartbeatInterval must be > 0");
    }
  }

  @Configuration(proxyBeanMethods = false)
  @EnableConfigurationProperties(TapConfig.class)
  static class TapPropertiesConfiguration {}
}
