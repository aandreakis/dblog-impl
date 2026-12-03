package io.github.aandreakis.dblog.sink.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.config.DbLogProperties;
import io.github.aandreakis.dblog.config.DbLogTableMappingProperties;
import io.github.aandreakis.dblog.config.DbLogTargetProperties;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability;
import io.github.aandreakis.dblog.sink.jdbc.JdbcTypedChangeEventSink;
import io.github.aandreakis.dblog.sink.jdbc.TargetTableResolver;
import io.github.aandreakis.dblog.tap.Tap;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConfiguredChangeEventSinkFactoryTests {
  @TempDir Path tempDir;

  @Test
  void rejectsRunsWithNoConfiguredSinks() {
    DbLogProperties properties = new DbLogProperties();

    assertThatThrownBy(
            () ->
                ConfiguredChangeEventSinkFactory.configuredChangeEventSink(
                    properties,
                    new RelationalSourceConfig(
                        "sourceA",
                        "jdbc:postgresql://localhost:5432/appdb",
                        "postgres",
                        "secret",
                        "appdb",
                        List.of("public.orders"),
                        Map.of(),
                        false),
                    new SimpleMeterRegistry(),
                    new DbLogRuntimeObservability()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("No DBLog output sink is configured")
        .hasMessageContaining("dblog.sink.noop.enabled=true");
  }

  @Test
  void allowsExplicitNoopSinkConfiguration() {
    DbLogProperties properties = new DbLogProperties();
    properties.getSink().getNoop().setEnabled(true);

    assertThat(
            ConfiguredChangeEventSinkFactory.configuredChangeEventSink(
                properties,
                new RelationalSourceConfig(
                    "sourceA",
                    "jdbc:postgresql://localhost:5432/appdb",
                    "postgres",
                    "secret",
                    "appdb",
                    List.of("public.orders"),
                    Map.of(),
                    false),
                new SimpleMeterRegistry(),
                new DbLogRuntimeObservability()))
        .isSameAs(NoOpChangeEventSink.instance());
  }

  @Test
  void retryingTargetSinkStopsPromptlyWhenShutdownIsRequested() throws Exception {
    CountDownLatch firstAttemptStarted = new CountDownLatch(1);
    AtomicInteger closeCalls = new AtomicInteger(0);
    AtomicReference<Throwable> appendFailure = new AtomicReference<>();
    ChangeEventSink delegate =
        new ChangeEventSink() {
          @Override
          public void appendEvents(List<io.github.aandreakis.dblog.core.model.ChangeEvent> events) {
            firstAttemptStarted.countDown();
            throw new IllegalStateException(
                "transient sink outage",
                new SQLTransientConnectionException("target temporarily unavailable"));
          }

          @Override
          public void close() {
            closeCalls.incrementAndGet();
          }
        };

    ChangeEventSink retryingSink =
        ConfiguredChangeEventSinkFactory.retryingTargetChangeEventSink(
            new DbLogRuntimeObservability(),
            delegate,
            Duration.ofMinutes(1),
            "postgres");

    Thread appendThread =
        new Thread(
            () -> {
              try {
                retryingSink.appendEvents(List.of());
              } catch (Throwable failure) {
                appendFailure.set(failure);
              }
            },
            "retrying-target-sink-test");
    appendThread.start();

    assertThat(firstAttemptStarted.await(5, TimeUnit.SECONDS)).isTrue();

    retryingSink.requestStop();
    appendThread.join(5_000L);

    assertThat(appendThread.isAlive()).isFalse();
    assertThat(appendFailure.get()).isInstanceOf(IllegalStateException.class);
    assertThat(appendFailure.get().getMessage()).contains("Sink retry loop was stopped");

    retryingSink.close();
    assertThat(closeCalls.get()).isEqualTo(1);
  }

  @Test
  void retryingTargetSinkRequestStopDoesNotInterruptActiveDelegateWriteAndWakesRetrySleepWithoutInterrupt()
      throws Exception {
    CountDownLatch delegateEntered = new CountDownLatch(1);
    CountDownLatch allowDelegateReturn = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean delegateObservedInterrupt =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    ChangeEventSink slowDelegate =
        events -> {
          delegateEntered.countDown();
          long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
          while (allowDelegateReturn.getCount() > 0 && System.nanoTime() < deadline) {
            if (Thread.currentThread().isInterrupted()) {
              delegateObservedInterrupt.set(true);
              break;
            }
            Thread.onSpinWait();
          }
        };

    ChangeEventSink retryingActive =
        ConfiguredChangeEventSinkFactory.retryingTargetChangeEventSink(
            new DbLogRuntimeObservability(), slowDelegate, Duration.ofMinutes(1), "postgres");
    Thread activeThread = new Thread(() -> retryingActive.appendEvents(List.of()), "sink-active-io");
    activeThread.start();
    assertThat(delegateEntered.await(5, TimeUnit.SECONDS)).isTrue();

    retryingActive.requestStop();
    // Give any erroneous Thread.interrupt() time to arrive while delegate is still running.
    Thread.sleep(50);
    allowDelegateReturn.countDown();
    activeThread.join(5_000L);

    assertThat(activeThread.isAlive()).isFalse();
    assertThat(delegateObservedInterrupt.get())
        .as("requestStop must not interrupt an active delegate JDBC/H2/NDJSON write")
        .isFalse();

    // Now verify sleeping retry backoff wakes immediately without setting thread interrupt flag.
    CountDownLatch enteredBackoff = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean threadInterruptedAfterWake =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    AtomicReference<Throwable> sleepFailure = new AtomicReference<>();
    ChangeEventSink failingDelegate =
        events -> {
          enteredBackoff.countDown();
          throw new IllegalStateException(
              "transient outage", new SQLTransientConnectionException("unavailable"));
        };
    ChangeEventSink retryingSleep =
        ConfiguredChangeEventSinkFactory.retryingTargetChangeEventSink(
            new DbLogRuntimeObservability(), failingDelegate, Duration.ofMinutes(1), "postgres");
    Thread sleepThread =
        new Thread(
            () -> {
              try {
                retryingSleep.appendEvents(List.of());
              } catch (Throwable ex) {
                threadInterruptedAfterWake.set(Thread.currentThread().isInterrupted());
                sleepFailure.set(ex);
              }
            },
            "sink-retry-backoff");
    sleepThread.start();
    assertThat(enteredBackoff.await(5, TimeUnit.SECONDS)).isTrue();
    Thread.sleep(30);

    retryingSleep.requestStop();
    sleepThread.join(5_000L);
    assertThat(sleepThread.isAlive()).isFalse();
    assertThat(sleepFailure.get()).isInstanceOf(IllegalStateException.class);
    assertThat(threadInterruptedAfterWake.get())
        .as("cooperative Condition signal must wake retry backoff without interrupting thread")
        .isFalse();
  }

  @Test
  void resolvesTargetMappingsFromSourceConfigWhenSchemasAreNotYetLoaded() {
    DbLogTargetProperties target = new DbLogTargetProperties();
    DbLogTableMappingProperties mapping = new DbLogTableMappingProperties();
    mapping.setSourceSchema("public");
    mapping.setSourceTable("orders");
    mapping.setTargetSchema("mirror");
    mapping.setTargetTable("orders_copy");
    target.getTableMappings().add(mapping);

    TargetTableResolver resolver =
        ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
            target,
            new RelationalSourceConfig(
                "sourceA",
                "jdbc:postgresql://localhost:5432/appdb",
                "postgres",
                "secret",
                null,
                List.of("public.orders"),
                Map.of(),
                false));

    assertThat(resolver.resolve(new TableId("appdb", "public", "orders")))
        .isEqualTo(new TableId("appdb", "mirror", "orders_copy"));
  }

  @Test
  void resolvesMySqlTargetMappingsAgainstRuntimeTableIdWhenDatabaseIsInferredFromJdbcUrl() {
    DbLogTargetProperties target = targetWithSampleOrdersMapping();

    TargetTableResolver resolver =
        ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
            target,
            new RelationalSourceConfig(
                "mysql-source",
                "jdbc:mysql://localhost:3306/app",
                "dblog",
                "secret",
                null,
                List.of("app.sample_orders"),
                Map.of(),
                false));

    assertThat(resolver.resolve(new TableId("mysql-source", "app", "sample_orders")))
        .isEqualTo(new TableId("mysql-source", "mirror", "sample_orders_copy"));
  }

  @Test
  void resolvesMySqlTargetMappingsAgainstRuntimeTableIdWhenDatabaseIsConfiguredExplicitly() {
    DbLogTargetProperties target = targetWithSampleOrdersMapping();

    TargetTableResolver resolver =
        ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
            target,
            new RelationalSourceConfig(
                "mysql-source",
                "jdbc:mysql://localhost:3306/ignored",
                "dblog",
                "secret",
                "app",
                List.of("app.sample_orders"),
                Map.of(),
                false));

    assertThat(resolver.resolve(new TableId("mysql-source", "app", "sample_orders")))
        .isEqualTo(new TableId("mysql-source", "mirror", "sample_orders_copy"));
  }

  @Test
  void rejectsMappingsThatReferenceUncapturedSourceTables() {
    DbLogTargetProperties target = new DbLogTargetProperties();
    DbLogTableMappingProperties mapping = new DbLogTableMappingProperties();
    mapping.setSourceSchema("public");
    mapping.setSourceTable("missing_orders");
    target.getTableMappings().add(mapping);

    assertThatThrownBy(
            () ->
                ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
                    target,
                    new RelationalSourceConfig(
                        "sourceA",
                        "jdbc:postgresql://localhost:5432/appdb",
                        "postgres",
                        "secret",
                        "appdb",
                        List.of("public.orders"),
                        Map.of(),
                        false)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("not captured");
  }

  @Test
  void withTapLabelsJdbcTypedChangeEventSinkAsTypedH2() throws Exception {
    Tap recordingTap = org.mockito.Mockito.mock(Tap.class);

    try (JdbcTypedChangeEventSink typedSink =
            JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-h2-tap-label"))) {
      ChangeEventSink wrapped = ConfiguredChangeEventSinkFactory.withTap(typedSink, recordingTap);
      ChangeEvent event =
          ChangeEventTestFixtures.fromRowMaps(
              new TableId("appdb", "public", "orders"),
              OperationType.INSERT,
              CaptureOrigin.LOG,
              Map.of("id", 1L),
              null,
              Map.of("id", 1L),
              new OpaqueSourcePosition("lsn:1"),
              "tx-1",
              null);
      wrapped.appendEvents(List.of(event));
    }

    org.mockito.ArgumentCaptor<String> sinkNameCaptor =
        org.mockito.ArgumentCaptor.forClass(String.class);
    org.mockito.Mockito.verify(recordingTap)
        .onSinkEvent(org.mockito.ArgumentMatchers.any(ChangeEvent.class), sinkNameCaptor.capture());
    assertThat(sinkNameCaptor.getValue()).isEqualTo("typed_h2");
  }

  @Test
  void resolvesCaseMismatchedTargetTableMappingUsingCapturedTableCasing() {
    DbLogTargetProperties target = new DbLogTargetProperties();
    DbLogTableMappingProperties mapping = new DbLogTableMappingProperties();
    mapping.setSourceSchema("public");
    mapping.setSourceTable("orders");
    mapping.setTargetSchema("analytics");
    mapping.setTargetTable("orders_replica");
    target.getTableMappings().add(mapping);

    TargetTableResolver resolver =
        ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
            target,
            new RelationalSourceConfig(
                "sourceA",
                "jdbc:postgresql://localhost:5432/appdb",
                "postgres",
                "secret",
                "appdb",
                List.of("public.Orders"),
                Map.of(),
                false));

    assertThat(resolver.resolve(new TableId("appdb", "public", "Orders")))
        .isEqualTo(new TableId("appdb", "analytics", "orders_replica"));
  }

  @Test
  void rejectsAmbiguousCaseInsensitiveTargetTableMappingWhenTwoCapturedTablesDifferOnlyByCase() {
    DbLogTargetProperties target = new DbLogTargetProperties();
    DbLogTableMappingProperties mapping = new DbLogTableMappingProperties();
    mapping.setSourceSchema("public");
    mapping.setSourceTable("ORDERS");
    mapping.setTargetSchema("analytics");
    mapping.setTargetTable("orders_replica");
    target.getTableMappings().add(mapping);

    assertThatThrownBy(
            () ->
                ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
                    target,
                    new RelationalSourceConfig(
                        "sourceA",
                        "jdbc:postgresql://localhost:5432/appdb",
                        "postgres",
                        "secret",
                        "appdb",
                        List.of("public.Orders", "public.orders"),
                        Map.of(),
                        false)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("ambiguous");
  }

  @Test
  void handlesDuplicateExactCapturedTablesWithCaseMismatchedMapping() {
    DbLogTargetProperties target = new DbLogTargetProperties();
    DbLogTableMappingProperties mapping = new DbLogTableMappingProperties();
    mapping.setSourceSchema("public");
    mapping.setSourceTable("orders");
    mapping.setTargetSchema("analytics");
    mapping.setTargetTable("orders_replica");
    target.getTableMappings().add(mapping);

    TargetTableResolver configResolver =
        ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
            target,
            new RelationalSourceConfig(
                "sourceA",
                "jdbc:postgresql://localhost:5432/appdb",
                "postgres",
                "secret",
                "appdb",
                List.of("public.Orders", "public.Orders"),
                Map.of(),
                false));
    assertThat(configResolver.resolve(new TableId("appdb", "public", "Orders")))
        .isEqualTo(new TableId("appdb", "analytics", "orders_replica"));

    io.github.aandreakis.dblog.core.schema.TableSchema ordersSchema =
        io.github.aandreakis.dblog.core.schema.TableSchema.create(
            new TableId("appdb", "public", "Orders"),
            List.of(
                new io.github.aandreakis.dblog.core.schema.ColumnDefinition(
                    "id", "bigint", io.github.aandreakis.dblog.core.schema.NeutralColumnType.INTEGER, true, false)),
            java.time.Instant.parse("2026-04-10T00:00:00Z"));
    TargetTableResolver schemaResolver =
        ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
            target, List.of(ordersSchema, ordersSchema));
    assertThat(schemaResolver.resolve(new TableId("appdb", "public", "Orders")))
        .isEqualTo(new TableId("appdb", "analytics", "orders_replica"));
  }

  @Test
  void rejectsDuplicateMappingsResolvingToSameCapturedTable() {
    DbLogTargetProperties target = new DbLogTargetProperties();
    DbLogTableMappingProperties first = new DbLogTableMappingProperties();
    first.setSourceSchema("public");
    first.setSourceTable("orders");
    first.setTargetSchema("analytics");
    first.setTargetTable("orders_a");
    DbLogTableMappingProperties second = new DbLogTableMappingProperties();
    second.setSourceSchema("public");
    second.setSourceTable("ORDERS");
    second.setTargetSchema("analytics");
    second.setTargetTable("orders_b");
    target.getTableMappings().addAll(List.of(first, second));

    assertThatThrownBy(
            () ->
                ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
                    target,
                    new RelationalSourceConfig(
                        "sourceA",
                        "jdbc:postgresql://localhost:5432/appdb",
                        "postgres",
                        "secret",
                        "appdb",
                        List.of("public.Orders"),
                        Map.of(),
                        false)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Duplicate target table mapping");
  }

  @Test
  void rejectsNullOrBlankMappingFieldsOnCapturedSchemaListOverload() {
    DbLogTargetProperties target = new DbLogTargetProperties();
    DbLogTableMappingProperties mapping = new DbLogTableMappingProperties();
    mapping.setSourceSchema(null);
    mapping.setSourceTable("orders");
    target.getTableMappings().add(mapping);

    io.github.aandreakis.dblog.core.schema.TableSchema ordersSchema =
        io.github.aandreakis.dblog.core.schema.TableSchema.create(
            new TableId("appdb", "public", "orders"),
            List.of(
                new io.github.aandreakis.dblog.core.schema.ColumnDefinition(
                    "id", "bigint", io.github.aandreakis.dblog.core.schema.NeutralColumnType.INTEGER, true, false)),
            java.time.Instant.parse("2026-04-10T00:00:00Z"));

    assertThatThrownBy(
            () ->
                ConfiguredChangeEventSinkFactory.configuredTargetTableResolver(
                    target, List.of(ordersSchema)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("source-schema");
  }

  @Test
  void withTapLabelsCompositeTypedH2AndNdjsonAndDelegatesRetryingSinkName() throws Exception {
    Tap recordingTap = org.mockito.Mockito.mock(Tap.class);
    DbLogProperties properties = new DbLogProperties();
    properties.getSink().getTypedH2().setPath(tempDir.resolve("typed-h2-composite"));
    properties.getSink().getNdjson().setPath(tempDir.resolve("events-composite.ndjson"));

    ChangeEvent event =
        ChangeEventTestFixtures.fromRowMaps(
            new TableId("appdb", "public", "orders"),
            OperationType.INSERT,
            CaptureOrigin.LOG,
            Map.of("id", 1L),
            null,
            Map.of("id", 1L),
            new OpaqueSourcePosition("lsn:1"),
            "tx-1",
            null);

    try (ChangeEventSink configured =
        ConfiguredChangeEventSinkFactory.configuredChangeEventSink(
            properties,
            new RelationalSourceConfig(
                "sourceA",
                "jdbc:postgresql://localhost:5432/appdb",
                "postgres",
                "secret",
                "appdb",
                List.of("public.orders"),
                Map.of(),
                false),
            new SimpleMeterRegistry(),
            new DbLogRuntimeObservability())) {
      ChangeEventSink wrapped = ConfiguredChangeEventSinkFactory.withTap(configured, recordingTap);
      wrapped.appendEvents(List.of(event));
    }

    org.mockito.ArgumentCaptor<String> compositeNames =
        org.mockito.ArgumentCaptor.forClass(String.class);
    org.mockito.Mockito.verify(recordingTap, org.mockito.Mockito.times(2))
        .onSinkEvent(org.mockito.ArgumentMatchers.any(ChangeEvent.class), compositeNames.capture());
    assertThat(compositeNames.getAllValues()).containsExactlyInAnyOrder("typed_h2", "ndjson");

    Tap retryingTap = org.mockito.Mockito.mock(Tap.class);
    try (JdbcTypedChangeEventSink typedDelegate =
            JdbcTypedChangeEventSink.forH2(tempDir.resolve("typed-h2-retrying-delegate"));
        ChangeEventSink retrying =
            ConfiguredChangeEventSinkFactory.retryingTargetChangeEventSink(
                new DbLogRuntimeObservability(),
                typedDelegate,
                Duration.ofMillis(10),
                "h2")) {
      ChangeEventSink wrappedRetrying = ConfiguredChangeEventSinkFactory.withTap(retrying, retryingTap);
      wrappedRetrying.appendEvents(List.of(event));
    }
    org.mockito.ArgumentCaptor<String> retryingName =
        org.mockito.ArgumentCaptor.forClass(String.class);
    org.mockito.Mockito.verify(retryingTap)
        .onSinkEvent(org.mockito.ArgumentMatchers.any(ChangeEvent.class), retryingName.capture());
    assertThat(retryingName.getValue()).isEqualTo("typed_h2");
  }

  private static DbLogTargetProperties targetWithSampleOrdersMapping() {
    DbLogTargetProperties target = new DbLogTargetProperties();
    DbLogTableMappingProperties mapping = new DbLogTableMappingProperties();
    mapping.setSourceSchema("app");
    mapping.setSourceTable("sample_orders");
    mapping.setTargetSchema("mirror");
    mapping.setTargetTable("sample_orders_copy");
    target.getTableMappings().add(mapping);
    return target;
  }
}
