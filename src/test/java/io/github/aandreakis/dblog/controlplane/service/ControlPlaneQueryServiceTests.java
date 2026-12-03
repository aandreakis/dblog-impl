package io.github.aandreakis.dblog.controlplane.service;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestStatus;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.request.DumpTableProgress;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.FullDumpRequiredSignal;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.SchemaUncertaintySignal;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.api.DumpProgressRepository;
import io.github.aandreakis.dblog.state.api.DumpRequestRepository;
import io.github.aandreakis.dblog.state.api.RuntimeStateStore;
import io.github.aandreakis.dblog.state.api.SchemaStateRepository;
import io.github.aandreakis.dblog.state.api.SourceOwnershipRepository;
import io.github.aandreakis.dblog.state.api.StreamPositionRepository;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ControlPlaneQueryServiceTests {
  @TempDir Path tempDir;

  @Test
  void loadsRuntimeRequestsSchemasAndSchemaIssuesFromStateStore() {
    Path statePath = tempDir.resolve("next-controlplane-query");
    TableId tableId = new TableId("sourceA", "appdb", "customers");
    TableSchema contractSchema = contractSchema(tableId);
    TableSchema observedSchema = observedSchema(tableId);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(statePath)) {
      DumpRequest request = new DumpRequest("42", DumpScope.TABLE, tableId, List.of());
      DumpRequest queued = new DumpRequest("45", DumpScope.ALL_TABLES, null, List.of());
      stateStore.dumpRequests().upsert(request);
      stateStore.dumpRequests().upsert(queued);
      stateStore.dumpRequests().saveStatus(DumpRequestStatus.active(request));
      stateStore.schemas().saveContractSchema(contractSchema);
      stateStore.schemas().saveObservedSchema(observedSchema);
      stateStore.schemas()
          .saveFullDumpRequiredSignal(
              new FullDumpRequiredSignal(
                  "sourceA",
                  tableId,
                  "contract and observed schema drift requires a full dump",
                  Instant.parse("2026-04-01T00:06:00Z")));
      stateStore.schemas()
          .saveSchemaUncertaintySignal(
              new SchemaUncertaintySignal(
                  "sourceA",
                  tableId,
                  "schema continuity is still being reconciled",
                  Instant.parse("2026-04-01T00:07:00Z"),
                  Instant.parse("2026-04-01T00:08:00Z"),
                  2));

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(
              stateStore,
              () ->
                  new RuntimeStatusProvider.RuntimeStatusSnapshot(
                      "runtime", "mysql", "UP", true, null),
              eventStore(tableId));

      Map<String, Object> runtime = queryService.runtimePayload();
      assertThat(runtime).containsEntry("mode", "runtime").containsEntry("adapter", "mysql");

      Map<String, Object> requests = queryService.requestsPayload(null, null);
      assertThat((List<?>) requests.get("requests")).hasSize(2);
      @SuppressWarnings("unchecked")
      Map<String, Integer> countsByState = (Map<String, Integer>) requests.get("countsByState");
      assertThat(countsByState)
          .containsEntry("ACTIVE", 1)
          .containsEntry("QUEUED", 1);
      assertThat(String.valueOf(requests))
          .contains("createdAt")
          .contains("updatedAt");

      Map<String, Object> schemas = queryService.runtimeSchemasPayload();
      assertThat(schemas).containsEntry("count", 1);
      assertThat(String.valueOf(schemas)).contains("FULL_DUMP_REQUIRED");
      assertThat(String.valueOf(schemas)).contains("legacy_note");

      Map<String, Object> issues = queryService.runtimeSchemaIssuesPayload();
      assertThat(String.valueOf(issues))
          .contains("contract and observed schema drift requires a full dump")
          .contains("schema continuity is still being reconciled");

      Map<String, Object> recentEvents = queryService.recentEventsPayload(10);
      assertThat(String.valueOf(recentEvents)).contains("request-batch-42");

      Map<String, Object> tableEvents = queryService.tableEventsPayload(tableId.displayName(), 10);
      assertThat(String.valueOf(tableEvents)).contains(tableId.displayName()).contains("source:42");
    }
  }

  @Test
  void exposesRuntimeMeasurementPayloadWhenMeterRegistryIsAvailable() {
    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("next-controlplane-query-metrics"))) {
      SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
      try {
      meterRegistry.counter("dblog.runtime.source_capture.polls.total", "adapter", "mysql").increment(3.0d);
      meterRegistry.counter("dblog.runtime.chunking.next_table_chunk.calls.total", "adapter", "mysql").increment(2.0d);
      meterRegistry.counter("dblog.runtime.request_coordinator.coordinate.calls.total", "adapter", "mysql").increment(4.0d);

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(
              stateStore,
              () ->
                  new RuntimeStatusProvider.RuntimeStatusSnapshot(
                      "runtime", "mysql", "UP", true, null),
              ControlPlaneEventStore.noop(),
              meterRegistry,
              "mysql");

      Map<String, Object> payload = queryService.metricsPayload();
      assertThat(String.valueOf(payload))
          .contains("sourceCapture")
          .contains("chunking")
          .contains("requestCoordinator")
          .contains("polls=3.0")
          .contains("nextTableChunkCalls=2.0")
          .contains("coordinateCalls=4.0");
      } finally {
        meterRegistry.close();
      }
    }
  }

  @Test
  void recordedEventPrimaryKeyIsStructuredMapWithDeterministicBinaryEncoding() {
    TableId blobs = new TableId("app", "public", "blobs");
    TableId composite = new TableId("app", "public", "orders");
    InMemoryControlPlaneEventStore store = new InMemoryControlPlaneEventStore(10);
    java.util.LinkedHashMap<String, Object> compositePk = new java.util.LinkedHashMap<>();
    compositePk.put("tenant", "acme");
    compositePk.put("order_id", 7L);
    store.record(
        "streaming",
        List.of(
            new ChangeEvent(
                blobs,
                OperationType.INSERT,
                CaptureOrigin.LOG,
                io.github.aandreakis.dblog.core.model.ImmutableRowImage.of(
                    Map.of("id", new byte[] {0x0A, 0x0B})),
                null,
                io.github.aandreakis.dblog.core.model.ImmutableRowImage.of(
                    Map.of("id", new byte[] {0x0A, 0x0B}, "label", "bin")),
                new OpaqueSourcePosition("lsn:1"),
                "tx-1",
                null),
            new ChangeEvent(
                composite,
                OperationType.UPDATE,
                CaptureOrigin.LOG,
                io.github.aandreakis.dblog.core.model.ImmutableRowImage.of(compositePk),
                null,
                io.github.aandreakis.dblog.core.model.ImmutableRowImage.of(compositePk),
                new OpaqueSourcePosition("lsn:2"),
                "tx-2",
                null)));

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("query-pk-map"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, RuntimeStatusProvider.idle(), store);

      Map<String, Object> recent = queryService.recentEventsPayload(10);
      @SuppressWarnings("unchecked")
      List<Map<String, Object>> events = (List<Map<String, Object>>) recent.get("events");
      assertThat(events).hasSize(2);
      assertThat(events.get(0).get("primaryKey")).isInstanceOf(Map.class);
      assertThat(events.get(1).get("primaryKey")).isInstanceOf(Map.class);
      @SuppressWarnings("unchecked")
      Map<String, Object> blobPk = (Map<String, Object>) events.get(0).get("primaryKey");
      assertThat(blobPk).containsEntry("id", "hex:0a0b");
      @SuppressWarnings("unchecked")
      Map<String, Object> compPk = (Map<String, Object>) events.get(1).get("primaryKey");
      assertThat(compPk).containsEntry("tenant", "acme").containsEntry("order_id", 7L);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void reportsRealActiveWindowForActiveTableAndAllTablesChunksAndNullWhenIdle() {
    Path statePath = tempDir.resolve("active-window-query");
    TableId customersId = new TableId("sourceA", "appdb", "customers");
    TableId ordersId = new TableId("sourceA", "appdb", "orders");
    TableSchema customersSchema = contractSchema(customersId);
    TableSchema ordersSchema = contractSchema(ordersId);

    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(statePath)) {
      stateStore.schemas().saveContractSchema(customersSchema);
      stateStore.schemas().saveContractSchema(ordersSchema);

      DumpRequest tableRequest = new DumpRequest("42", DumpScope.TABLE, customersId, List.of());
      DumpRequest allTablesRequest = new DumpRequest("45", DumpScope.ALL_TABLES, null, List.of());
      stateStore.dumpRequests().upsert(tableRequest);
      stateStore.dumpRequests().upsert(allTablesRequest);
      stateStore.dumpRequests().saveStatus(DumpRequestStatus.active(tableRequest));

      Chunk firstChunk =
          Chunk.fromMapRows(
              "42",
              customersId.displayName(),
              customersSchema,
              null,
              List.of(Map.of("id", 10L, "name", "Alice")),
              "10",
              false);
      DumpTableProgress afterFirstChunk =
          DumpTableProgress.initial("42", customersId.displayName(), customersSchema.fingerprint())
              .captureRequestUpperBound(customersSchema, "100")
              .completeChunk(firstChunk);
      Chunk secondChunk =
          Chunk.fromMapRows(
              "42",
              customersId.displayName(),
              customersSchema,
              "10",
              List.of(Map.of("id", 20L, "name", "Bob")),
              "20",
              false);
      WatermarkWindow firstWindow =
          new WatermarkWindow(new WatermarkToken("lw-1"), new WatermarkToken("hw-1"));
      DumpTableProgress activeProgress = afterFirstChunk.beginChunk(secondChunk, firstWindow);
      stateStore.dumpProgress().save(activeProgress);

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(
              stateStore,
              () ->
                  new RuntimeStatusProvider.RuntimeStatusSnapshot(
                      "runtime", "mysql", "UP", true, null));

      Map<String, Object> runtimeStatus = queryService.runtimeStatusPayload();
      Map<String, Object> requestsSection = (Map<String, Object>) runtimeStatus.get("requests");
      Map<String, Object> activeRequestWindow =
          (Map<String, Object>) requestsSection.get("activeRequestWindow");
      assertThat(activeRequestWindow)
          .isNotNull()
          .containsEntry("table", customersId.displayName())
          .containsEntry("lowWatermark", "lw-1")
          .containsEntry("highWatermark", "hw-1")
          .containsEntry("chunkActive", true)
          .containsEntry("activeChunkStartAfter", "10")
          .containsEntry("lastCompletedPrimaryKey", "10")
          .containsEntry("requestUpperBoundPrimaryKey", "100");

      Map<String, Object> singleRequest = queryService.requestPayload("42");
      assertThat(singleRequest.get("activeWindow")).isEqualTo(activeRequestWindow);

      Map<String, Object> listPayload = queryService.requestsPayload(null, null);
      List<Map<String, Object>> listed = (List<Map<String, Object>>) listPayload.get("requests");
      assertThat(listed).hasSize(2);
      assertThat(listed.get(0).get("activeWindow")).isEqualTo(activeRequestWindow);
      assertThat(listed.get(1).get("activeWindow")).isNull();

      // Completing the chunk clears active watermarks -> activeWindow returns to null.
      stateStore.dumpProgress().save(activeProgress.completeChunk(secondChunk));
      Map<String, Object> statusAfterComplete = queryService.runtimeStatusPayload();
      assertThat(((Map<String, Object>) statusAfterComplete.get("requests")).get("activeRequestWindow"))
          .isNull();
      assertThat(queryService.requestPayload("42").get("activeWindow")).isNull();

      // Mark TABLE request completed and activate ALL_TABLES request with an open chunk on orders.
      stateStore.dumpRequests().saveStatus(DumpRequestStatus.completed(tableRequest, List.of()));
      stateStore.dumpRequests().saveStatus(DumpRequestStatus.active(allTablesRequest));
      Chunk ordersChunk =
          Chunk.fromMapRows(
              "45",
              ordersId.displayName(),
              ordersSchema,
              null,
              List.of(Map.of("id", 5L, "name", "Order-5")),
              "5",
              false);
      WatermarkWindow ordersWindow =
          new WatermarkWindow(new WatermarkToken("lw-2"), new WatermarkToken("hw-2"));
      DumpTableProgress ordersActiveProgress =
          DumpTableProgress.initial("45", ordersId.displayName(), ordersSchema.fingerprint())
              .captureRequestUpperBound(ordersSchema, "50")
              .beginChunk(ordersChunk, ordersWindow);
      stateStore.dumpProgress().save(ordersActiveProgress);

      Map<String, Object> allTablesPayload = queryService.requestPayload("45");
      Map<String, Object> allTablesWindow =
          (Map<String, Object>) allTablesPayload.get("activeWindow");
      assertThat(allTablesWindow)
          .isNotNull()
          .containsEntry("table", ordersId.displayName())
          .containsEntry("lowWatermark", "lw-2")
          .containsEntry("highWatermark", "hw-2")
          .containsEntry("chunkActive", true)
          .containsEntry("activeChunkStartAfter", null)
          .containsEntry("lastCompletedPrimaryKey", null)
          .containsEntry("requestUpperBoundPrimaryKey", "50");

      Map<String, Object> statusAllTables = queryService.runtimeStatusPayload();
      assertThat(((Map<String, Object>) statusAllTables.get("requests")).get("activeRequestWindow"))
          .isEqualTo(allTablesWindow);

      // A FAILED request must report activeWindow=null even if stale progress still exists in H2.
      stateStore
          .dumpRequests()
          .saveStatus(DumpRequestStatus.failed(allTablesRequest, "simulated mid-chunk failure"));
      assertThat(queryService.requestPayload("45").get("activeWindow")).isNull();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void reportsActiveWindowViaDumpProgressFallbackWhenDumpRequestsIsNotJdbc() {
    Path statePath = tempDir.resolve("active-window-fallback");
    TableId ordersId = new TableId("sourceA", "appdb", "orders");
    TableSchema ordersSchema = contractSchema(ordersId);

    try (H2RuntimeStateStore backing = new H2RuntimeStateStore(statePath)) {
      backing.schemas().saveContractSchema(ordersSchema);
      DumpRequest allTablesRequest = new DumpRequest("99", DumpScope.ALL_TABLES, null, List.of());
      backing.dumpRequests().upsert(allTablesRequest);
      backing.dumpRequests().saveStatus(DumpRequestStatus.active(allTablesRequest));

      Chunk chunk =
          Chunk.fromMapRows(
              "99",
              ordersId.displayName(),
              ordersSchema,
              null,
              List.of(Map.of("id", 1L, "name", "Row-1")),
              "1",
              false);
      WatermarkWindow window =
          new WatermarkWindow(new WatermarkToken("lw-fb"), new WatermarkToken("hw-fb"));
      backing
          .dumpProgress()
          .save(
              DumpTableProgress.initial("99", ordersId.displayName(), ordersSchema.fingerprint())
                  .captureRequestUpperBound(ordersSchema, "10")
                  .beginChunk(chunk, window));

      DumpRequestRepository wrappedRequests =
          (DumpRequestRepository)
              java.lang.reflect.Proxy.newProxyInstance(
                  DumpRequestRepository.class.getClassLoader(),
                  new Class<?>[] {DumpRequestRepository.class},
                  (proxy, method, args) -> method.invoke(backing.dumpRequests(), args));
      RuntimeStateStore nonJdbcStore =
          new RuntimeStateStore() {
            @Override
            public StreamPositionRepository streamPositions() {
              return backing.streamPositions();
            }

            @Override
            public DumpRequestRepository dumpRequests() {
              return wrappedRequests;
            }

            @Override
            public DumpProgressRepository dumpProgress() {
              return backing.dumpProgress();
            }

            @Override
            public SchemaStateRepository schemas() {
              return backing.schemas();
            }

            @Override
            public SourceOwnershipRepository ownership() {
              return backing.ownership();
            }

            @Override
            public void invalidateRuntimeStateForPkChange(String sourceId, String reason) {
              backing.invalidateRuntimeStateForPkChange(sourceId, reason);
            }
          };

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(nonJdbcStore, RuntimeStatusProvider.idle());
      Map<String, Object> reqPayload = queryService.requestPayload("99");
      Map<String, Object> activeWindow = (Map<String, Object>) reqPayload.get("activeWindow");
      assertThat(activeWindow)
          .isNotNull()
          .containsEntry("table", ordersId.displayName())
          .containsEntry("lowWatermark", "lw-fb")
          .containsEntry("highWatermark", "hw-fb")
          .containsEntry("chunkActive", true);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void runtimeSchemasPayloadBatchLoadsObservedSchemasWithoutPerTableNPlusOneQueries() {
    Path statePath = tempDir.resolve("schemas-batch-load");
    try (H2RuntimeStateStore backing = new H2RuntimeStateStore(statePath)) {
      for (int i = 1; i <= 5; i++) {
        TableId id = new TableId("sourceA", "appdb", "table_" + i);
        backing.schemas().saveContractSchema(contractSchema(id));
        if (i % 2 == 1) {
          backing.schemas().saveObservedSchema(observedSchema(id));
        }
      }

      java.util.concurrent.atomic.AtomicInteger loadAllObservedCalls =
          new java.util.concurrent.atomic.AtomicInteger();
      java.util.concurrent.atomic.AtomicInteger perTableObservedCalls =
          new java.util.concurrent.atomic.AtomicInteger();

      SchemaStateRepository countingSchemas =
          (SchemaStateRepository)
              java.lang.reflect.Proxy.newProxyInstance(
                  SchemaStateRepository.class.getClassLoader(),
                  new Class<?>[] {SchemaStateRepository.class},
                  (proxy, method, args) -> {
                    if ("loadAllObservedSchemas".equals(method.getName())) {
                      loadAllObservedCalls.incrementAndGet();
                    } else if ("loadObservedSchema".equals(method.getName())) {
                      perTableObservedCalls.incrementAndGet();
                    }
                    return method.invoke(backing.schemas(), args);
                  });

      RuntimeStateStore wrappedStore =
          new RuntimeStateStore() {
            @Override
            public StreamPositionRepository streamPositions() {
              return backing.streamPositions();
            }

            @Override
            public DumpRequestRepository dumpRequests() {
              return backing.dumpRequests();
            }

            @Override
            public DumpProgressRepository dumpProgress() {
              return backing.dumpProgress();
            }

            @Override
            public SchemaStateRepository schemas() {
              return countingSchemas;
            }

            @Override
            public SourceOwnershipRepository ownership() {
              return backing.ownership();
            }

            @Override
            public void invalidateRuntimeStateForPkChange(String sourceId, String reason) {
              backing.invalidateRuntimeStateForPkChange(sourceId, reason);
            }
          };

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(wrappedStore, RuntimeStatusProvider.idle());

      Map<String, Object> payload = queryService.runtimeSchemasPayload();
      assertThat(payload).containsEntry("count", 5);
      List<Map<String, Object>> schemas = (List<Map<String, Object>>) payload.get("schemas");
      assertThat(schemas).hasSize(5);
      assertThat(
              schemas.stream().filter(entry -> entry.get("observedSchema") != null).count())
          .isEqualTo(3L);
      assertThat(loadAllObservedCalls.get())
          .as("runtimeSchemasPayload must batch-load observed schemas in one query")
          .isEqualTo(1);
      assertThat(perTableObservedCalls.get())
          .as("runtimeSchemasPayload must not issue N+1 per-table loadObservedSchema calls")
          .isZero();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void tableEventsPayloadPollsEventStoreOnceSoCountAlwaysMatchesEventsList() {
    TableId tableId = new TableId("sourceA", "appdb", "customers");
    ControlPlaneEventStore.RecordedEvent first =
        new ControlPlaneEventStore.RecordedEvent(
            "streaming",
            Instant.parse("2026-04-01T00:00:01Z"),
            ChangeEventTestFixtures.fromRowMaps(
                tableId,
                OperationType.INSERT,
                CaptureOrigin.LOG,
                Map.of("id", 1L),
                null,
                Map.of("id", 1L),
                new OpaqueSourcePosition("lsn:1"),
                "tx-1",
                null));
    ControlPlaneEventStore.RecordedEvent second =
        new ControlPlaneEventStore.RecordedEvent(
            "streaming",
            Instant.parse("2026-04-01T00:00:02Z"),
            ChangeEventTestFixtures.fromRowMaps(
                tableId,
                OperationType.INSERT,
                CaptureOrigin.LOG,
                Map.of("id", 2L),
                null,
                Map.of("id", 2L),
                new OpaqueSourcePosition("lsn:2"),
                "tx-2",
                null));

    java.util.concurrent.atomic.AtomicInteger polls =
        new java.util.concurrent.atomic.AtomicInteger();
    ControlPlaneEventStore concurrentEventStore =
        new ControlPlaneEventStore() {
          @Override
          public void record(String stageLabel, List<ChangeEvent> events) {}

          @Override
          public List<RecordedEvent> recentEvents(int limit) {
            return List.of();
          }

          @Override
          public List<RecordedEvent> recentEventsForTable(String tableDisplayName, int limit) {
            // Simulate concurrent arrival between consecutive polls.
            return polls.incrementAndGet() == 1 ? List.of(first) : List.of(first, second);
          }

          @Override
          public List<TableEventSummary> tableSummaries() {
            return List.of();
          }

          @Override
          public int recentEventWindowSize() {
            return 0;
          }

          @Override
          public long cumulativeEventsObserved() {
            return 0L;
          }
        };

    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("table-events-single-poll"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, RuntimeStatusProvider.idle(), concurrentEventStore);

      Map<String, Object> payload = queryService.tableEventsPayload(tableId.displayName(), 10);
      List<Map<String, Object>> events = (List<Map<String, Object>>) payload.get("events");
      assertThat(polls.get()).isEqualTo(1);
      assertThat(payload.get("recentEventCount")).isEqualTo(events.size());
      assertThat(events).hasSize(1);
    }
  }

  private static InMemoryControlPlaneEventStore eventStore(TableId tableId) {
    InMemoryControlPlaneEventStore eventStore = new InMemoryControlPlaneEventStore(10);
    eventStore.record(
        "request-batch-42",
        List.of(
            ChangeEventTestFixtures.fromRowMaps(
                tableId,
                OperationType.UPDATE,
                CaptureOrigin.SELECT,
                java.util.Map.of("id", 42),
                null,
                java.util.Map.of("id", 42, "name", "Alice"),
                new OpaqueSourcePosition("source:42"),
                null,
                "42")));
    return eventStore;
  }

  private static TableSchema contractSchema(TableId tableId) {
    return TableSchema.create(
        tableId,
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
        Instant.parse("2026-04-01T00:00:00Z"));
  }

  private static TableSchema observedSchema(TableId tableId) {
    return TableSchema.create(
        tableId,
        List.of(
            new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
            new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true),
            new ColumnDefinition("legacy_note", "json", NeutralColumnType.UNSUPPORTED, false, true)),
        Instant.parse("2026-04-01T00:05:00Z"));
  }
}
