package io.github.aandreakis.dblog.boot;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.config.DbLogProperties;
import io.github.aandreakis.dblog.tap.ActiveTap;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.tap.TapConfig;

import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.context.support.GenericApplicationContext;

class DbLogImplApplicationTests {
  @Test
  void delegatesRuntimeModeToSpringBootLauncher() throws Exception {
    AtomicInteger springCalls = new AtomicInteger();

    int exitCode =
        DbLogImplApplication.run(
            new String[] {"--dblog.boot-mode=runtime"},
            args -> {
              springCalls.incrementAndGet();
              GenericApplicationContext context = new GenericApplicationContext();
              context.refresh();
              return context;
            });

    assertThat(exitCode).isZero();
    assertThat(springCalls.get()).isEqualTo(1);
  }

  @Test
  void defaultsToSpringBootLauncherWhenBootModeIsMissing() throws Exception {
    AtomicInteger springCalls = new AtomicInteger();

    int exitCode =
        DbLogImplApplication.run(
            new String[0],
            args -> {
              springCalls.incrementAndGet();
              GenericApplicationContext context = new GenericApplicationContext();
              context.refresh();
              return context;
            });

    assertThat(exitCode).isZero();
    assertThat(springCalls.get()).isEqualTo(1);
  }

  @Test
  void rejectsTapEnabledWithoutControlPlaneBecauseNothingWouldDrainTheTapQueue() {
    TapConfig tapConfig = new TapConfig();
    tapConfig.setEnabled(true);
    DbLogProperties properties = new DbLogProperties();
    properties.getControlPlane().setEnabled(false);

    assertThatThrownBy(() -> new DbLogImplApplication().tap(tapConfig, properties))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("dblog.tap.enabled=true requires dblog.control-plane.enabled=true");
  }

  @Test
  void acceptsTapWithControlPlaneAndDisabledTapWithoutControlPlane() {
    DbLogProperties properties = new DbLogProperties();
    TapConfig disabled = new TapConfig();
    assertThat(new DbLogImplApplication().tap(disabled, properties)).isSameAs(NoopTap.INSTANCE);

    TapConfig enabled = new TapConfig();
    enabled.setEnabled(true);
    properties.getControlPlane().setEnabled(true);
    assertThat(new DbLogImplApplication().tap(enabled, properties)).isInstanceOf(ActiveTap.class);
  }
}
