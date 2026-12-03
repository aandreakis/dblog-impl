package io.github.aandreakis.dblog.boot;

import io.github.aandreakis.dblog.adapter.mysql.MySqlSourceAdapter;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceAdapter;
import io.github.aandreakis.dblog.config.DbLogProperties;
import io.github.aandreakis.dblog.tap.ActiveTap;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.tap.Tap;
import io.github.aandreakis.dblog.tap.TapConfig;
import io.github.aandreakis.dblog.verification.scenario.ScenarioModeExecutor;
import java.util.List;
import java.util.Objects;
import java.util.function.IntConsumer;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
@ConfigurationPropertiesScan(
    basePackages = {
      "io.github.aandreakis.dblog.config",
      "io.github.aandreakis.dblog.tap"
    })
public class DbLogImplApplication {
  public static void main(String[] args) {
    run(
        args,
        launcherArgs -> SpringApplication.run(DbLogImplApplication.class, launcherArgs),
        System::exit);
  }

  static int run(
      String[] args,
      SpringApplicationLauncher springApplicationLauncher,
      IntConsumer exitHandler) {
    Objects.requireNonNull(exitHandler, "exitHandler");
    int exitCode = run(args, springApplicationLauncher);
    if (exitCode != 0) {
      exitHandler.accept(exitCode);
    }
    return exitCode;
  }

  static int run(String[] args, SpringApplicationLauncher springApplicationLauncher) {
    ConfigurableApplicationContext context = springApplicationLauncher.run(args);
    return SpringApplication.exit(context);
  }

  @Bean
  SourceAdapterRegistry sourceAdapterRegistry() {
    return new SourceAdapterRegistry(List.of(new MySqlSourceAdapter(), new PostgresSourceAdapter()));
  }

  @Bean
  NextPrimaryLaunchPlanner nextPrimaryLaunchPlanner() {
    return new NextPrimaryLaunchPlanner();
  }

  /**
   * Single place where the dispatch between {@link NoopTap} and {@link ActiveTap} happens.
   * Downstream components just depend on {@link Tap} and don't branch on configuration. When the
   * tap is off, the bean returns the shared {@link NoopTap} singleton whose empty-body methods
   * the JIT inlines to zero.
   */
  @Bean
  Tap tap(TapConfig tapConfig, DbLogProperties properties) {
    if (!tapConfig.isEnabled()) {
      return NoopTap.INSTANCE;
    }
    if (!properties.getControlPlane().isEnabled()) {
      // Only the control plane's /api/v1/tap/stream route drains the tap queue. Without it the
      // pump blocks for good once the queue fills.
      throw new IllegalStateException(
          "dblog.tap.enabled=true requires dblog.control-plane.enabled=true: the tap stream is"
              + " served only by the control plane, and without a reader the tap queue fills and"
              + " blocks the pump. Enable the control plane or set dblog.tap.enabled=false.");
    }
    String sourceId = properties.getSource() == null ? null : properties.getSource().getId();
    if (sourceId == null || sourceId.isBlank()) {
      sourceId = "unknown";
    }
    return new ActiveTap(tapConfig, java.util.UUID.randomUUID().toString(), sourceId);
  }

  @Bean
  NextPrimaryRuntimeSupport nextPrimaryRuntimeSupport(
      SourceAdapterRegistry adapterRegistry, Tap tap) {
    return new NextPrimaryRuntimeSupport(adapterRegistry, System.out, tap);
  }

  @Bean
  ScenarioModeExecutor scenarioModeExecutor() {
    return new ScenarioModeExecutor();
  }

  @Bean
  SpringBootPrimaryRunner springBootPrimaryRunner(
      SourceAdapterRegistry adapterRegistry,
      NextPrimaryLaunchPlanner launchPlanner,
      NextPrimaryRuntimeSupport runtimeSupport,
      ScenarioModeExecutor scenarioModeExecutor) {
    return new SpringBootPrimaryRunner(
        adapterRegistry, launchPlanner, runtimeSupport, scenarioModeExecutor);
  }

  @Bean
  ApplicationRunner dbLogApplicationRunner(
      SpringBootPrimaryRunner runner, DbLogProperties properties) {
    return args -> runner.run(properties);
  }

  @FunctionalInterface
  interface SpringApplicationLauncher {
    ConfigurableApplicationContext run(String[] args);
  }
}
