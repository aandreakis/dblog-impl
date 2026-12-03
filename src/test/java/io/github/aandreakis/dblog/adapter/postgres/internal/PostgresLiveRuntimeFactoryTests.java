package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLiveStreamingRuntime;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceCheckpointStore;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PostgresLiveRuntimeFactoryTests {
  @TempDir Path tempDir;

  @Test
  void buildsStreamRequestFromConfigAndLoadedCheckpoint() throws Exception {
    AtomicReference<PostgresPgoutputStreamRequest> capturedRequest = new AtomicReference<>();
    Connection replicationConnection = mock(Connection.class);
    PostgresLiveRuntimeFactory factory =
        new PostgresLiveRuntimeFactory(
            (connection, request) -> {
              assertThat(connection).isSameAs(replicationConnection);
              capturedRequest.set(request);
              return new PostgresPgoutputStream() {
                @Override
                public java.util.Optional<java.nio.ByteBuffer> readPending() {
                  return java.util.Optional.empty();
                }

                @Override
                public java.util.Optional<PostgresLsn> lastReceiveLsn() {
                  return java.util.Optional.empty();
                }

                @Override
                public void setAppliedLsn(PostgresLsn lsn) {}

                @Override
                public void setFlushedLsn(PostgresLsn lsn) {}

                @Override
                public void forceUpdateStatus() {}

                @Override
                public void close() {}
              };
            },
            new PostgresReplicationResourcesPreflight(
                new PostgresPublicationManager() {
                  @Override
                  public java.util.Optional<PostgresPublicationState> readPublication(
                      java.sql.Connection connection, String databaseName, String publicationName) {
                    return java.util.Optional.empty();
                  }

                  @Override
                  public PostgresPublicationState ensurePublication(
                      java.sql.Connection connection, PostgresPublicationConfig config) {
                    return new PostgresPublicationState(
                        config.databaseName(),
                        config.publicationName(),
                        false,
                        false,
                        true,
                        true,
                        true,
                        false,
                        false,
                        config.capturedTables().stream()
                            .map(tableId -> new PostgresPublicationTableState(tableId, false, false))
                            .toList());
                  }
                },
                new PostgresReplicationSlotManager() {
                  @Override
                  public java.util.Optional<PostgresReplicationSlotState> readSlot(
                      java.sql.Connection connection, String slotName) {
                    return java.util.Optional.empty();
                  }

                  @Override
                  public PostgresReplicationSlotState ensureLogicalSlot(
                      java.sql.Connection connection, PostgresReplicationSlotConfig config) {
                    return new PostgresReplicationSlotState(
                        config.slotName(),
                        "logical",
                        config.databaseName(),
                        config.pluginName(),
                        config.temporary(),
                        false,
                        config.twoPhase(),
                        config.failover(),
                        java.util.Optional.of(PostgresLsn.parse("0/2A")),
                        java.util.Optional.empty(),
                        "",
                        "");
                  }
                }),
            new JdbcPostgresReplicaIdentityInspector() {
              @Override
              public java.util.Optional<PostgresReplicaIdentityState> readReplicaIdentity(
                  java.sql.Connection connection,
                  io.github.aandreakis.dblog.core.model.TableId tableId) {
                return java.util.Optional.of(
                    new PostgresReplicaIdentityState(tableId, PostgresReplicaIdentity.FULL));
              }
            },
            new PostgresReplicaIdentityPolicy(),
            new FakePostgresVisibilityProbe());
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("appdb", "public", "customers"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "text", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("postgres-live-runtime-factory"));
        Connection sqlConnection =
            DriverManager.getConnection("jdbc:h2:mem:postgres_live_factory;DB_CLOSE_DELAY=-1")) {
      PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);
      checkpointStore.save("sourceA", PostgresLsn.parse("0/2A"));

      var opened =
          factory.open(
              new RelationalSourceConfig(
                  "sourceA",
                  "jdbc:postgresql://127.0.0.1:5432/appdb",
                  "postgres",
                  "secret",
                  "appdb",
                  List.of("public.customers"),
                  Map.of(
                      "postgres.publicationName", "runtime_pub",
                      "postgres.slotName", "runtime_slot",
                      "postgres.statusInterval", "PT4S"),
                  false),
              sqlConnection,
              replicationConnection,
              List.of(schema),
              new JdbcPostgresChunkReader(),
              new JdbcPostgresWatermarkTableHelper(),
              new JdbcPostgresHeartbeatTableHelper(),
              checkpointStore, NoopTap.INSTANCE);

      assertThat(opened.runtime()).isInstanceOf(PostgresLiveStreamingRuntime.class);
      assertThat(opened.loadedCheckpointDisplayValue()).isEqualTo("0/2A");
      assertThat(capturedRequest.get()).isNotNull();
      assertThat(capturedRequest.get().slotName()).isEqualTo("runtime_slot");
      assertThat(capturedRequest.get().publicationName()).isEqualTo("runtime_pub");
      assertThat(capturedRequest.get().startLsn()).isEqualTo(PostgresLsn.parse("0/2A"));
      assertThat(capturedRequest.get().statusInterval()).isEqualTo(java.time.Duration.ofSeconds(4));
    }
  }

  /**
   * When the stream factory throws, the factory must NOT close the caller-provided replication
   * connection. Ownership stays with the caller (the adapter) until the runtime is successfully
   * returned; the adapter then closes via {@link
   * io.github.aandreakis.dblog.adapter.api.SourceConnections#close()}.
   */
  @Test
  void doesNotCloseCallerProvidedReplicationConnectionWhenStreamFactoryThrows() throws Exception {
    java.util.concurrent.atomic.AtomicBoolean replicationConnectionClosed =
        new java.util.concurrent.atomic.AtomicBoolean(false);
    Connection replicationConnection = mock(Connection.class);
    org.mockito.Mockito.doAnswer(
            invocation -> {
              replicationConnectionClosed.set(true);
              return null;
            })
        .when(replicationConnection)
        .close();
    PostgresLiveRuntimeFactory factory =
        new PostgresLiveRuntimeFactory(
            (connection, request) -> {
              throw new java.sql.SQLException("simulated stream-open failure");
            },
            new PostgresReplicationResourcesPreflight(
                new PostgresPublicationManager() {
                  @Override
                  public java.util.Optional<PostgresPublicationState> readPublication(
                      java.sql.Connection c, String d, String p) {
                    return java.util.Optional.empty();
                  }
                  @Override
                  public PostgresPublicationState ensurePublication(
                      java.sql.Connection c, PostgresPublicationConfig cfg) {
                    return new PostgresPublicationState(
                        cfg.databaseName(), cfg.publicationName(), false, false, true, true, true,
                        false, false,
                        cfg.capturedTables().stream()
                            .map(t -> new PostgresPublicationTableState(t, false, false))
                            .toList());
                  }
                },
                new PostgresReplicationSlotManager() {
                  @Override
                  public java.util.Optional<PostgresReplicationSlotState> readSlot(
                      java.sql.Connection c, String s) {
                    return java.util.Optional.empty();
                  }
                  @Override
                  public PostgresReplicationSlotState ensureLogicalSlot(
                      java.sql.Connection c, PostgresReplicationSlotConfig cfg) {
                    return new PostgresReplicationSlotState(
                        cfg.slotName(), "logical", cfg.databaseName(), cfg.pluginName(),
                        cfg.temporary(), false, cfg.twoPhase(), cfg.failover(),
                        java.util.Optional.of(PostgresLsn.parse("0/2A")),
                        java.util.Optional.empty(), "", "");
                  }
                }),
            new JdbcPostgresReplicaIdentityInspector() {
              @Override
              public java.util.Optional<PostgresReplicaIdentityState> readReplicaIdentity(
                  java.sql.Connection c, io.github.aandreakis.dblog.core.model.TableId t) {
                return java.util.Optional.of(
                    new PostgresReplicaIdentityState(t, PostgresReplicaIdentity.FULL));
              }
            },
            new PostgresReplicaIdentityPolicy(),
            new FakePostgresVisibilityProbe());
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("appdb", "public", "customers"),
            List.of(
                new ColumnDefinition(
                    "id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("stream-failure"));
        Connection sqlConnection =
            DriverManager.getConnection("jdbc:h2:mem:pg_stream_fail;DB_CLOSE_DELAY=-1")) {
      PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);
      checkpointStore.save("sourceA", PostgresLsn.parse("0/2A"));

      org.assertj.core.api.Assertions.assertThatThrownBy(
              () ->
                  factory.open(
                      new RelationalSourceConfig(
                          "sourceA",
                          "jdbc:postgresql://127.0.0.1:5432/appdb",
                          "postgres",
                          "secret",
                          "appdb",
                          List.of("public.customers"),
                          Map.of("postgres.publicationName", "pub", "postgres.slotName", "slot"),
                          false),
                      sqlConnection,
                      replicationConnection,
                      List.of(schema),
                      new JdbcPostgresChunkReader(),
                      new JdbcPostgresWatermarkTableHelper(),
                      new JdbcPostgresHeartbeatTableHelper(),
                      checkpointStore, NoopTap.INSTANCE))
          .isInstanceOf(Exception.class);

      assertThat(replicationConnectionClosed.get())
          .as(
              "factory must not close the caller-provided replication connection; the caller owns"
                  + " it until a runtime is returned")
          .isFalse();
    }
  }

  @Test
  void failsClosedWhenTheLocalCheckpointIsAheadOfTheServerWal() throws Exception {
    FakePostgresVisibilityProbe probe = new FakePostgresVisibilityProbe();
    probe.walInsertLsn = PostgresLsn.parse("0/20");
    PostgresLiveRuntimeFactory factory = factoryWithSlot(java.util.Optional.empty(), probe);

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("checkpoint-ahead"));
        Connection sqlConnection =
            DriverManager.getConnection("jdbc:h2:mem:pg_checkpoint_ahead;DB_CLOSE_DELAY=-1")) {
      PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);
      checkpointStore.save("sourceA", PostgresLsn.parse("0/2A"));

      org.assertj.core.api.Assertions.assertThatThrownBy(
              () -> open(factory, sqlConnection, checkpointStore))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("ahead of the server's current WAL insert position 0/20")
          .hasMessageContaining("full dump required");
      assertThat(stateStore.schemas().loadFullDumpRequiredSignals())
          .singleElement()
          .satisfies(signal -> assertThat(signal.reason()).contains("0/2A"));
    }
  }

  @Test
  void refusesToOpenWhenACapturedTableIsPartitioned() throws Exception {
    FakePostgresVisibilityProbe probe = new FakePostgresVisibilityProbe();
    PostgresLiveRuntimeFactory factory = factoryWithSlot(java.util.Optional.empty(), probe, true);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("partitioned"));
        Connection sqlConnection =
            DriverManager.getConnection("jdbc:h2:mem:pg_partitioned;DB_CLOSE_DELAY=-1")) {
      PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);

      org.assertj.core.api.Assertions.assertThatThrownBy(
              () -> open(factory, sqlConnection, checkpointStore))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("must be leaf tables")
          .hasMessageContaining("appdb.public.customers is a partitioned table");
      assertThat(probe.calls).isEmpty();
    }
  }

  @Test
  void opensWhenTheSlotConfirmedPositionIsAboveTheLocalCheckpoint() throws Exception {
    // Logged as a warning (only possible after automatic flush or an external slot advance),
    // not a failure.
    FakePostgresVisibilityProbe probe = new FakePostgresVisibilityProbe();
    PostgresLiveRuntimeFactory factory =
        factoryWithSlot(java.util.Optional.of(PostgresLsn.parse("0/40")), probe);

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("slot-confirmed-ahead"));
        Connection sqlConnection =
            DriverManager.getConnection("jdbc:h2:mem:pg_slot_confirmed_ahead;DB_CLOSE_DELAY=-1")) {
      PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);
      checkpointStore.save("sourceA", PostgresLsn.parse("0/2A"));

      assertThat(open(factory, sqlConnection, checkpointStore).runtime())
          .isInstanceOf(PostgresLiveStreamingRuntime.class);
      assertThat(probe.calls).containsExactly("wal_insert_lsn");
      assertThat(stateStore.schemas().loadFullDumpRequiredSignals()).isEmpty();
    }
  }

  @Test
  void skipsTheServerWalCheckWithoutALocalCheckpointAndDefersTheCapture() throws Exception {
    FakePostgresVisibilityProbe probe = new FakePostgresVisibilityProbe();
    PostgresLiveRuntimeFactory factory = factoryWithSlot(java.util.Optional.empty(), probe);

    try (H2RuntimeStateStore stateStore =
            new H2RuntimeStateStore(tempDir.resolve("no-checkpoint"));
        Connection sqlConnection =
            DriverManager.getConnection("jdbc:h2:mem:pg_no_checkpoint;DB_CLOSE_DELAY=-1")) {
      PostgresSourceCheckpointStore checkpointStore = new PostgresSourceCheckpointStore(stateStore);

      open(factory, sqlConnection, checkpointStore);

      // The capture runs lazily at the runtime's first guarded read, not at open.
      assertThat(probe.calls).isEmpty();
    }
  }

  @Test
  void autoDerivedPublicationAndSlotNamesRespect63ByteLimitAvoidCollisionsAndStayConsistent()
      throws Exception {
    String prefix = "company_region_prod_analytics_cluster_primary_orders_shard_";
    String longSourceA = prefix + "001_alpha_suffix";
    String longSourceB = prefix + "002_beta_suffix";
    String boundary59 = "a".repeat(59);
    String boundary60 = "b".repeat(60);
    String shortSource = "sourceA";

    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("appdb", "public", "customers"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));

    RelationalSourceConfig shortConfig =
        new RelationalSourceConfig(
            shortSource,
            "jdbc:postgresql://127.0.0.1:5432/appdb",
            "postgres",
            "secret",
            "appdb",
            List.of("public.customers"),
            Map.of(),
            false);
    PostgresReplicationResourcesRequest shortPreflight =
        PostgresReplicationResourcesRequestFactory.build(shortConfig, List.of(schema));
    assertThat(shortPreflight.publication().publicationName()).isEqualTo("pub_sourcea");
    assertThat(shortPreflight.slot().slotName()).isEqualTo("slot_sourcea");

    for (String sourceId : List.of(boundary59, boundary60, longSourceA, longSourceB)) {
      RelationalSourceConfig config =
          new RelationalSourceConfig(
              sourceId,
              "jdbc:postgresql://127.0.0.1:5432/appdb",
              "postgres",
              "secret",
              "appdb",
              List.of("public.customers"),
              Map.of(),
              false);
      PostgresReplicationResourcesRequest preflightRequest =
          PostgresReplicationResourcesRequestFactory.build(config, List.of(schema));
      String pubName = preflightRequest.publication().publicationName();
      String slotName = preflightRequest.slot().slotName();

      assertThat(pubName)
          .startsWith("pub_")
          .matches("[a-z0-9_]+");
      assertThat(pubName.getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
          .isLessThanOrEqualTo(63);
      assertThat(slotName)
          .startsWith("slot_")
          .matches("[a-z0-9_]+");
      assertThat(slotName.getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
          .isLessThanOrEqualTo(63);

      // Runtime factory must derive the exact same publication and slot names as preflight.
      AtomicReference<PostgresPgoutputStreamRequest> capturedStreamRequest = new AtomicReference<>();
      PostgresLiveRuntimeFactory factory =
          factoryCapturingStreamRequest(capturedStreamRequest, new FakePostgresVisibilityProbe());
      try (H2RuntimeStateStore stateStore =
              new H2RuntimeStateStore(tempDir.resolve("pg-name-" + sourceId.hashCode()));
          Connection sqlConnection =
              DriverManager.getConnection(
                  "jdbc:h2:mem:pg_name_" + Math.abs(sourceId.hashCode()) + ";DB_CLOSE_DELAY=-1")) {
        var opened =
            factory.open(
                config,
                sqlConnection,
                mock(Connection.class),
                List.of(schema),
                new JdbcPostgresChunkReader(),
                new JdbcPostgresWatermarkTableHelper(),
                new JdbcPostgresHeartbeatTableHelper(),
                new PostgresSourceCheckpointStore(stateStore),
                NoopTap.INSTANCE);
        assertThat(capturedStreamRequest.get().publicationName()).isEqualTo(pubName);
        assertThat(capturedStreamRequest.get().slotName()).isEqualTo(slotName);
        opened.runtime().close();
      }
    }

    // Distinct long sourceIds sharing a 59-char prefix must produce distinct truncated names.
    PostgresReplicationResourcesRequest reqA =
        PostgresReplicationResourcesRequestFactory.build(
            new RelationalSourceConfig(
                longSourceA,
                "jdbc:postgresql://127.0.0.1:5432/appdb",
                "postgres",
                "secret",
                "appdb",
                List.of("public.customers"),
                Map.of(),
                false),
            List.of(schema));
    PostgresReplicationResourcesRequest reqB =
        PostgresReplicationResourcesRequestFactory.build(
            new RelationalSourceConfig(
                longSourceB,
                "jdbc:postgresql://127.0.0.1:5432/appdb",
                "postgres",
                "secret",
                "appdb",
                List.of("public.customers"),
                Map.of(),
                false),
            List.of(schema));
    assertThat(reqA.publication().publicationName())
        .isNotEqualTo(reqB.publication().publicationName());
    assertThat(reqA.slot().slotName()).isNotEqualTo(reqB.slot().slotName());
  }

  @Test
  void autoDerivedPublicationAndSlotNamesAvoidCollisionsForShortPunctuatedAndUnicodeSourceIds() {
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("appdb", "public", "customers"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));

    List<String> distinctSources =
        List.of("prod-east", "prod.east", "prod_east", "\u03b1\u03b2\u03b3", "\u65e5\u672c\u8a9e", "a-".repeat(40));
    java.util.Set<String> derivedPubs = new java.util.HashSet<>();
    java.util.Set<String> derivedSlots = new java.util.HashSet<>();
    for (String sourceId : distinctSources) {
      PostgresReplicationResourcesRequest req =
          PostgresReplicationResourcesRequestFactory.build(
              new RelationalSourceConfig(
                  sourceId,
                  "jdbc:postgresql://127.0.0.1:5432/appdb",
                  "postgres",
                  "secret",
                  "appdb",
                  List.of("public.customers"),
                  Map.of(),
                  false),
              List.of(schema));
      String pubName = req.publication().publicationName();
      String slotName = req.slot().slotName();
      assertThat(pubName).startsWith("pub_").matches("[a-z0-9_]+");
      assertThat(pubName.getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
          .isLessThanOrEqualTo(63);
      assertThat(slotName).startsWith("slot_").matches("[a-z0-9_]+");
      assertThat(slotName.getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
          .isLessThanOrEqualTo(63);
      assertThat(derivedPubs.add(pubName))
          .as("publication name must not collide for sourceId=%s (%s)", sourceId, pubName)
          .isTrue();
      assertThat(derivedSlots.add(slotName))
          .as("slot name must not collide for sourceId=%s (%s)", sourceId, slotName)
          .isTrue();
    }
  }

  private static PostgresLiveRuntimeFactory factoryCapturingStreamRequest(
      AtomicReference<PostgresPgoutputStreamRequest> capturedRequest,
      FakePostgresVisibilityProbe probe) {
    return new PostgresLiveRuntimeFactory(
        (connection, request) -> {
          capturedRequest.set(request);
          return new PostgresPgoutputStream() {
            @Override
            public java.util.Optional<java.nio.ByteBuffer> readPending() {
              return java.util.Optional.empty();
            }

            @Override
            public java.util.Optional<PostgresLsn> lastReceiveLsn() {
              return java.util.Optional.empty();
            }

            @Override
            public void setAppliedLsn(PostgresLsn lsn) {}

            @Override
            public void setFlushedLsn(PostgresLsn lsn) {}

            @Override
            public void forceUpdateStatus() {}

            @Override
            public void close() {}
          };
        },
        new PostgresReplicationResourcesPreflight(
            new PostgresPublicationManager() {
              @Override
              public java.util.Optional<PostgresPublicationState> readPublication(
                  java.sql.Connection c, String d, String p) {
                return java.util.Optional.empty();
              }

              @Override
              public PostgresPublicationState ensurePublication(
                  java.sql.Connection c, PostgresPublicationConfig cfg) {
                return new PostgresPublicationState(
                    cfg.databaseName(),
                    cfg.publicationName(),
                    false,
                    false,
                    true,
                    true,
                    true,
                    false,
                    false,
                    cfg.capturedTables().stream()
                        .map(t -> new PostgresPublicationTableState(t, false, false))
                        .toList());
              }
            },
            new PostgresReplicationSlotManager() {
              @Override
              public java.util.Optional<PostgresReplicationSlotState> readSlot(
                  java.sql.Connection c, String s) {
                return java.util.Optional.empty();
              }

              @Override
              public PostgresReplicationSlotState ensureLogicalSlot(
                  java.sql.Connection c, PostgresReplicationSlotConfig cfg) {
                return new PostgresReplicationSlotState(
                    cfg.slotName(),
                    "logical",
                    cfg.databaseName(),
                    cfg.pluginName(),
                    cfg.temporary(),
                    false,
                    cfg.twoPhase(),
                    cfg.failover(),
                    java.util.Optional.of(PostgresLsn.parse("0/10")),
                    java.util.Optional.empty(),
                    "",
                    "");
              }
            }),
        new JdbcPostgresReplicaIdentityInspector() {
          @Override
          public java.util.Optional<PostgresReplicaIdentityState> readReplicaIdentity(
              java.sql.Connection c, io.github.aandreakis.dblog.core.model.TableId t) {
            return java.util.Optional.of(
                new PostgresReplicaIdentityState(t, PostgresReplicaIdentity.FULL));
          }
        },
        new PostgresReplicaIdentityPolicy(),
        probe);
  }

  private static io.github.aandreakis.dblog.adapter.api.OpenedSourceRuntime<?> open(
      PostgresLiveRuntimeFactory factory,
      Connection sqlConnection,
      PostgresSourceCheckpointStore checkpointStore)
      throws Exception {
    TableSchema schema =
        TableSchema.create(
            new io.github.aandreakis.dblog.core.model.TableId("appdb", "public", "customers"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));
    return factory.open(
        new RelationalSourceConfig(
            "sourceA",
            "jdbc:postgresql://127.0.0.1:5432/appdb",
            "postgres",
            "secret",
            "appdb",
            List.of("public.customers"),
            Map.of("postgres.publicationName", "pub", "postgres.slotName", "slot"),
            false),
        sqlConnection,
        mock(Connection.class),
        List.of(schema),
        new JdbcPostgresChunkReader(),
        new JdbcPostgresWatermarkTableHelper(),
        new JdbcPostgresHeartbeatTableHelper(),
        checkpointStore,
        NoopTap.INSTANCE);
  }

  private static PostgresLiveRuntimeFactory factoryWithSlot(
      java.util.Optional<PostgresLsn> confirmedFlushLsn, FakePostgresVisibilityProbe probe) {
    return factoryWithSlot(confirmedFlushLsn, probe, false);
  }

  private static PostgresLiveRuntimeFactory factoryWithSlot(
      java.util.Optional<PostgresLsn> confirmedFlushLsn,
      FakePostgresVisibilityProbe probe,
      boolean capturedTablePartitioned) {
    return new PostgresLiveRuntimeFactory(
        (connection, request) ->
            new PostgresPgoutputStream() {
              @Override
              public java.util.Optional<java.nio.ByteBuffer> readPending() {
                return java.util.Optional.empty();
              }

              @Override
              public java.util.Optional<PostgresLsn> lastReceiveLsn() {
                return java.util.Optional.empty();
              }

              @Override
              public void setAppliedLsn(PostgresLsn lsn) {}

              @Override
              public void setFlushedLsn(PostgresLsn lsn) {}

              @Override
              public void forceUpdateStatus() {}

              @Override
              public void close() {}
            },
        new PostgresReplicationResourcesPreflight(
            new PostgresPublicationManager() {
              @Override
              public java.util.Optional<PostgresPublicationState> readPublication(
                  java.sql.Connection c, String d, String p) {
                return java.util.Optional.empty();
              }

              @Override
              public PostgresPublicationState ensurePublication(
                  java.sql.Connection c, PostgresPublicationConfig cfg) {
                return new PostgresPublicationState(
                    cfg.databaseName(), cfg.publicationName(), false, false, true, true, true,
                    false, false,
                    cfg.capturedTables().stream()
                        .map(t -> new PostgresPublicationTableState(t, false, false))
                        .toList());
              }
            },
            new PostgresReplicationSlotManager() {
              @Override
              public java.util.Optional<PostgresReplicationSlotState> readSlot(
                  java.sql.Connection c, String s) {
                return java.util.Optional.empty();
              }

              @Override
              public PostgresReplicationSlotState ensureLogicalSlot(
                  java.sql.Connection c, PostgresReplicationSlotConfig cfg) {
                return new PostgresReplicationSlotState(
                    cfg.slotName(), "logical", cfg.databaseName(), cfg.pluginName(),
                    cfg.temporary(), false, cfg.twoPhase(), cfg.failover(),
                    java.util.Optional.of(PostgresLsn.parse("0/10")),
                    confirmedFlushLsn, "", "");
              }
            }),
        new JdbcPostgresReplicaIdentityInspector() {
          @Override
          public java.util.Optional<PostgresReplicaIdentityState> readReplicaIdentity(
              java.sql.Connection c, io.github.aandreakis.dblog.core.model.TableId t) {
            return java.util.Optional.of(
                new PostgresReplicaIdentityState(
                    t, PostgresReplicaIdentity.FULL, capturedTablePartitioned, false));
          }
        },
        new PostgresReplicaIdentityPolicy(),
        probe);
  }
}
