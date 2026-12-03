package io.github.aandreakis.dblog.controlplane.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpPrincipal;
import com.sun.net.httpserver.HttpServer;
import io.github.aandreakis.dblog.controlplane.service.ControlPlaneCommandService;
import io.github.aandreakis.dblog.controlplane.service.ControlPlaneQueryService;
import io.github.aandreakis.dblog.controlplane.service.InMemoryControlPlaneEventStore;
import io.github.aandreakis.dblog.controlplane.service.RuntimeStatusProvider;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.reconcile.Chunk;
import io.github.aandreakis.dblog.core.reconcile.WatermarkWindow;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.request.DumpRequestStatus;
import io.github.aandreakis.dblog.core.request.DumpScope;
import io.github.aandreakis.dblog.core.request.DumpTableProgress;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.h2.H2RuntimeStateStore;
import io.github.aandreakis.dblog.tap.ActiveTap;
import io.github.aandreakis.dblog.tap.TapConfig;
import io.github.aandreakis.dblog.tap.TapHttpHandler;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ControlPlaneHttpHandlerTests {
  @TempDir Path tempDir;

  @Test
  void controlPlaneExecutorsUseAbortPolicyAndNeverRunOverflowOnCallerThread() throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("exec-policy"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));

      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0, false, 1, 1, 65536);
      server.start();
      try {
        Field serverField = ControlPlaneHttpServer.class.getDeclaredField("server");
        serverField.setAccessible(true);
        HttpServer httpServer = (HttpServer) serverField.get(server);
        Executor httpExecutor = httpServer.getExecutor();
        assertThat(httpExecutor).isInstanceOf(ThreadPoolExecutor.class);
        ThreadPoolExecutor httpPool = (ThreadPoolExecutor) httpExecutor;
        assertThat(httpPool.getRejectedExecutionHandler())
            .as("HttpServer executor must use AbortPolicy rather than CallerRunsPolicy")
            .isInstanceOf(ThreadPoolExecutor.AbortPolicy.class);

        Field executorField = ControlPlaneHttpServer.class.getDeclaredField("executor");
        executorField.setAccessible(true);
        ThreadPoolExecutor workPool = (ThreadPoolExecutor) executorField.get(server);
        assertThat(workPool.getRejectedExecutionHandler())
            .as("Control-plane worker executor must use AbortPolicy rather than CallerRunsPolicy")
            .isInstanceOf(ThreadPoolExecutor.AbortPolicy.class);

        Field tapExecutorField = ControlPlaneHttpServer.class.getDeclaredField("tapExecutor");
        tapExecutorField.setAccessible(true);
        ThreadPoolExecutor tapPool = (ThreadPoolExecutor) tapExecutorField.get(server);
        assertThat(tapPool.getRejectedExecutionHandler())
            .as("Control-plane tap executor must use AbortPolicy rather than CallerRunsPolicy")
            .isInstanceOf(ThreadPoolExecutor.AbortPolicy.class);

        CountDownLatch workerEntered = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        AtomicBoolean overflowRanOnCaller = new AtomicBoolean(false);
        Thread callerThread = Thread.currentThread();
        try {
          // Task 1 occupies the single worker thread.
          workPool.execute(
              () -> {
                workerEntered.countDown();
                try {
                  releaseWorker.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                  Thread.currentThread().interrupt();
                }
              });
          assertThat(workerEntered.await(2, TimeUnit.SECONDS)).isTrue();
          // Task 2 fills the single queue slot.
          workPool.execute(() -> {});
          // Task 3 must be rejected immediately rather than running inline on callerThread.
          assertThatThrownBy(
                  () ->
                      workPool.execute(
                          () -> {
                            if (Thread.currentThread() == callerThread) {
                              overflowRanOnCaller.set(true);
                            }
                          }))
              .isInstanceOf(RejectedExecutionException.class);
          assertThat(overflowRanOnCaller.get()).isFalse();
        } finally {
          releaseWorker.countDown();
        }
      } finally {
        server.stop();
      }
    }
  }

  @Test
  void postToTapStreamWhenTapNotAttachedReturns405Not503() throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("tap-405"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      SyntheticHttpExchange ex = new SyntheticHttpExchange("POST", "/api/v1/tap/stream", "", Map.of());
      apiHandler.handle(ex);

      assertThat(ex.statusCode).isEqualTo(405);
      assertThat(ex.responseHeaders.getFirst("Allow")).isEqualTo("GET");
    }
  }

  @Test
  void saturatedWorkerPoolReturns503ServiceUnavailableCleanlyWithoutBlockingDispatcher()
      throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("overload-503"))) {
      CountDownLatch firstRequestEntered = new CountDownLatch(1);
      CountDownLatch releaseFirstRequest = new CountDownLatch(1);
      AtomicInteger calls = new AtomicInteger();
      RuntimeStatusProvider blockingStatusProvider =
          () -> {
            if (calls.incrementAndGet() == 1) {
              firstRequestEntered.countDown();
              try {
                releaseFirstRequest.await(5, TimeUnit.SECONDS);
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
              }
            }
            return new RuntimeStatusProvider.RuntimeStatusSnapshot(
                "runtime", "postgres", "UP", true, "ready");
          };
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, blockingStatusProvider);
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));

      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0, false, 1, 1, 65536);
      server.start();
      try {
        HttpHandler dispatch = server.dispatchHandler();
        SyntheticHttpExchange ex1 =
            new SyntheticHttpExchange("GET", "/api/v1/runtime/health", "", Map.of());
        SyntheticHttpExchange ex2 =
            new SyntheticHttpExchange("GET", "/api/v1/runtime/health", "", Map.of());
        SyntheticHttpExchange ex3 =
            new SyntheticHttpExchange("GET", "/api/v1/runtime/health", "", Map.of());

        // Request 1 pins the single worker thread.
        dispatch.handle(ex1);
        assertThat(firstRequestEntered.await(2, TimeUnit.SECONDS)).isTrue();

        // Request 2 occupies the single queue slot.
        dispatch.handle(ex2);

        // Request 3 must immediately fail with 503 Service Unavailable without blocking caller.
        dispatch.handle(ex3);
        assertThat(ex3.awaitClosed(1, TimeUnit.SECONDS)).isTrue();
        assertThat(ex3.statusCode).isEqualTo(503);
        assertThat(ex3.responseHeaders.getFirst("Retry-After")).isEqualTo("1");
        assertThat(ex3.responseHeaders.getFirst("Connection")).isEqualTo("close");
        assertThat(ex3.responseText()).contains("\"error\":\"service_unavailable\"");

        // Release request 1 so both in-flight and queued requests complete with 200.
        releaseFirstRequest.countDown();
        assertThat(ex1.awaitClosed(2, TimeUnit.SECONDS)).isTrue();
        assertThat(ex2.awaitClosed(2, TimeUnit.SECONDS)).isTrue();
        assertThat(ex1.statusCode).isEqualTo(200);
        assertThat(ex2.statusCode).isEqualTo(200);
      } finally {
        releaseFirstRequest.countDown();
        server.stop();
      }
    }
  }

  @Test
  void activeTapStreamDoesNotStarveControlPlaneHealthOnSingleWorkerServer() throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("tap-isolation"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));

      TapConfig tapConfig = new TapConfig();
      tapConfig.setEnabled(true);
      tapConfig.setQueueCapacity(16);
      ActiveTap tap = new ActiveTap(tapConfig, "run-iso", "src-iso");
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0, false, 1, 1, 65536);
      server.attachTap(new TapHttpHandler(tap));
      server.start();
      try {
        HttpHandler dispatch = server.dispatchHandler();
        CountDownLatch tapHeadersSent = new CountDownLatch(1);
        SyntheticHttpExchange tapEx =
            new SyntheticHttpExchange(
                "GET", "/api/v1/tap/stream", "", Map.of(), new ByteArrayOutputStream(), tapHeadersSent);

        dispatch.handle(tapEx);
        assertThat(tapHeadersSent.await(2, TimeUnit.SECONDS)).isTrue();

        // Even with executorMaxThreads=1 and an open tap stream, health responds 200 immediately.
        SyntheticHttpExchange healthEx =
            new SyntheticHttpExchange("GET", "/api/v1/runtime/health", "", Map.of());
        dispatch.handle(healthEx);
        assertThat(healthEx.awaitClosed(2, TimeUnit.SECONDS)).isTrue();
        assertThat(healthEx.statusCode).isEqualTo(200);
        assertThat(healthEx.responseText()).contains("\"status\":\"UP\"");
      } finally {
        server.stop();
      }
    }
  }

  @Test
  void malformedTemporalPrimaryKeyLiteralsReturn400BadRequestInsteadOf500() throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("temporal-400"))) {
      TableId dateTable = new TableId("app", "public", "events_by_date");
      TableId timeTable = new TableId("app", "public", "events_by_time");
      TableId tsTable = new TableId("app", "public", "events_by_ts");
      TableId compositeTable = new TableId("app", "public", "events_by_dt");

      stateStore.schemas().saveContractSchema(
          TableSchema.create(
              dateTable,
              List.of(
                  new ColumnDefinition("day", "date", NeutralColumnType.DATE, true, 1, false),
                  new ColumnDefinition("val", "varchar", NeutralColumnType.STRING, false, 0, true)),
              Instant.parse("2026-01-01T00:00:00Z")));
      stateStore.schemas().saveContractSchema(
          TableSchema.create(
              timeTable,
              List.of(
                  new ColumnDefinition("at_time", "time", NeutralColumnType.TIME, true, 1, false),
                  new ColumnDefinition("val", "varchar", NeutralColumnType.STRING, false, 0, true)),
              Instant.parse("2026-01-01T00:00:00Z")));
      stateStore.schemas().saveContractSchema(
          TableSchema.create(
              tsTable,
              List.of(
                  new ColumnDefinition(
                      "created_at", "timestamp without time zone", NeutralColumnType.TIMESTAMP, true, 1, false),
                  new ColumnDefinition("val", "varchar", NeutralColumnType.STRING, false, 0, true)),
              Instant.parse("2026-01-01T00:00:00Z")));
      stateStore.schemas().saveContractSchema(
          TableSchema.create(
              compositeTable,
              List.of(
                  new ColumnDefinition("day", "date", NeutralColumnType.DATE, true, 1, false),
                  new ColumnDefinition("at_time", "time", NeutralColumnType.TIME, true, 2, false)),
              Instant.parse("2026-01-01T00:00:00Z")));

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      SyntheticHttpExchange badDate =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"events_by_date"},"primaryKeyLiterals":["not-a-valid-date"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(badDate);
      assertThat(badDate.statusCode).isEqualTo(400);
      assertThat(badDate.responseText())
          .contains("\"error\":\"bad_request\"")
          .contains("day")
          .contains("not-a-valid-date");

      SyntheticHttpExchange badTime =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"events_by_time"},"primaryKeyLiterals":["25:99:99"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(badTime);
      assertThat(badTime.statusCode).isEqualTo(400);
      assertThat(badTime.responseText())
          .contains("\"error\":\"bad_request\"")
          .contains("at_time")
          .contains("25:99:99");

      SyntheticHttpExchange badTs =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"events_by_ts"},"primaryKeyLiterals":["not-a-ts"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(badTs);
      assertThat(badTs.statusCode).isEqualTo(400);
      assertThat(badTs.responseText())
          .contains("\"error\":\"bad_request\"")
          .contains("created_at")
          .contains("not-a-ts");

      SyntheticHttpExchange badComposite =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"events_by_dt"},"primaryKeyLiterals":["(2026-01-01,bad-time)"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(badComposite);
      assertThat(badComposite.statusCode).isEqualTo(400);
      assertThat(badComposite.responseText())
          .contains("\"error\":\"bad_request\"")
          .contains("bad-time");
    }
  }

  @Test
  void directDateTimeParseExceptionFromGatewayMapsTo400BadRequest() throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("dtpe-400"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> {
                throw new DateTimeParseException("Text 'bad' could not be parsed", "bad", 0);
              });
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      SyntheticHttpExchange ex =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              "{\"scope\":\"ALL_TABLES\"}",
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(ex);

      assertThat(ex.statusCode).isEqualTo(400);
      assertThat(ex.responseText()).contains("\"error\":\"bad_request\"");
    }
  }

  @Test
  void singlePassPathDecodingPreservesPlusAndDecodesEncodedPercentAndRejectsMultiSegmentPaths()
      throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("url-decode"))) {
      stateStore.dumpRequests().upsert(new DumpRequest("req+1", DumpScope.ALL_TABLES, null, List.of()));
      stateStore.dumpRequests().upsert(new DumpRequest("req%1", DumpScope.ALL_TABLES, null, List.of()));
      stateStore.dumpRequests().upsert(new DumpRequest("req/1", DumpScope.ALL_TABLES, null, List.of()));
      stateStore.dumpRequests().upsert(new DumpRequest("req-\u00e9", DumpScope.ALL_TABLES, null, List.of()));

      TableId plusTable = new TableId("app", "public", "a+b");
      TableId pctTable = new TableId("app", "public", "t%1");
      InMemoryControlPlaneEventStore eventStore = new InMemoryControlPlaneEventStore(50);
      eventStore.record(
          "streaming",
          List.of(
              new ChangeEvent(
                  plusTable,
                  OperationType.INSERT,
                  CaptureOrigin.LOG,
                  ImmutableRowImage.of(Map.of("id", 1L)),
                  null,
                  ImmutableRowImage.of(Map.of("id", 1L)),
                  new OpaqueSourcePosition("lsn-1"),
                  "tx-1",
                  null),
              new ChangeEvent(
                  pctTable,
                  OperationType.INSERT,
                  CaptureOrigin.LOG,
                  ImmutableRowImage.of(Map.of("id", 2L)),
                  null,
                  ImmutableRowImage.of(Map.of("id", 2L)),
                  new OpaqueSourcePosition("lsn-2"),
                  "tx-2",
                  null)));

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider(), eventStore);
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      SyntheticHttpExchange plusReq =
          new SyntheticHttpExchange("GET", "/api/v1/requests/req+1", "", Map.of());
      apiHandler.handle(plusReq);
      assertThat(plusReq.statusCode).isEqualTo(200);
      assertThat(plusReq.responseText()).contains("\"requestId\":\"req+1\"");

      SyntheticHttpExchange pctReq =
          new SyntheticHttpExchange("GET", "/api/v1/requests/req%251", "", Map.of());
      apiHandler.handle(pctReq);
      assertThat(pctReq.statusCode).isEqualTo(200);
      assertThat(pctReq.responseText()).contains("\"requestId\":\"req%1\"");

      SyntheticHttpExchange slashReq =
          new SyntheticHttpExchange("GET", "/api/v1/requests/req%2F1", "", Map.of());
      apiHandler.handle(slashReq);
      assertThat(slashReq.statusCode).isEqualTo(200);
      assertThat(slashReq.responseText()).contains("\"requestId\":\"req/1\"");

      SyntheticHttpExchange utf8Req =
          new SyntheticHttpExchange("GET", "/api/v1/requests/req-%C3%A9", "", Map.of());
      apiHandler.handle(utf8Req);
      assertThat(utf8Req.statusCode).isEqualTo(200);
      assertThat(utf8Req.responseText()).contains("\"requestId\":\"req-\u00e9\"");

      SyntheticHttpExchange plusTableEvents =
          new SyntheticHttpExchange("GET", "/api/v1/events/tables/app.public.a+b", "", Map.of());
      apiHandler.handle(plusTableEvents);
      assertThat(plusTableEvents.statusCode).isEqualTo(200);
      assertThat(plusTableEvents.responseText())
          .contains("\"tableDisplayName\":\"app.public.a+b\"")
          .contains("\"recentEventCount\":1");

      SyntheticHttpExchange pctTableEvents =
          new SyntheticHttpExchange("GET", "/api/v1/events/tables/app.public.t%251", "", Map.of());
      apiHandler.handle(pctTableEvents);
      assertThat(pctTableEvents.statusCode).isEqualTo(200);
      assertThat(pctTableEvents.responseText())
          .contains("\"tableDisplayName\":\"app.public.t%1\"")
          .contains("\"recentEventCount\":1");

      SyntheticHttpExchange multiSegEvents =
          new SyntheticHttpExchange("GET", "/api/v1/events/tables/foo/bar/baz", "", Map.of());
      apiHandler.handle(multiSegEvents);
      assertThat(multiSegEvents.statusCode).isEqualTo(404);

      SyntheticHttpExchange multiSegReq =
          new SyntheticHttpExchange("GET", "/api/v1/requests/a/b", "", Map.of());
      apiHandler.handle(multiSegReq);
      assertThat(multiSegReq.statusCode).isEqualTo(404);

      SyntheticHttpExchange doubleSlashReq =
          new SyntheticHttpExchange("GET", "/api/v1/requests//", "", Map.of());
      apiHandler.handle(doubleSlashReq);
      assertThat(doubleSlashReq.statusCode).isEqualTo(404);

      SyntheticHttpExchange doubleSlashEvents =
          new SyntheticHttpExchange("GET", "/api/v1/events/tables//", "", Map.of());
      apiHandler.handle(doubleSlashEvents);
      assertThat(doubleSlashEvents.statusCode).isEqualTo(404);

      assertThat(ControlPlaneHttpServer.decodePathSegment("req+1")).isEqualTo("req+1");
      assertThat(ControlPlaneHttpServer.decodePathSegment("req%2520")).isEqualTo("req%20");
      assertThatThrownBy(() -> ControlPlaneHttpServer.decodePathSegment("req%2"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("malformed percent-encoding");
      assertThatThrownBy(() -> ControlPlaneHttpServer.decodePathSegment("req%ZZ"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("malformed percent-encoding");
    }
  }

  @Test
  void postRequestsRejectsNullNonStringAndOverlongFieldsWith400() throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("validation-400"))) {
      TableId kvStrings = new TableId("app", "public", "kv_strings");
      stateStore.schemas().saveContractSchema(
          TableSchema.create(
              kvStrings,
              List.of(
                  new ColumnDefinition("id", "varchar", NeutralColumnType.STRING, true, 1, false),
                  new ColumnDefinition("val", "varchar", NeutralColumnType.STRING, false, 0, true)),
              Instant.parse("2026-01-01T00:00:00Z")));

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      List<String> invalidBodies =
          List.of(
              // JSON null inside primaryKeyLiterals
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"kv_strings"},"primaryKeyLiterals":[null]}
              """,
              // Non-string entries inside primaryKeyLiterals
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"kv_strings"},"primaryKeyLiterals":[123]}
              """,
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"kv_strings"},"primaryKeyLiterals":[true]}
              """,
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"kv_strings"},"primaryKeyLiterals":[{"k":"v"}]}
              """,
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"kv_strings"},"primaryKeyLiterals":[["nested"]]}
              """,
              // Non-string scope
              "{\"scope\":123}",
              "{\"scope\":true}",
              "{\"scope\":[\"ALL_TABLES\"]}",
              // Non-string table fields
              """
              {"scope":"TABLE","table":{"databaseName":123,"schemaName":"public","tableName":"kv_strings"}}
              """,
              """
              {"scope":"TABLE","table":{"databaseName":"app","schemaName":["public"],"tableName":"kv_strings"}}
              """,
              """
              {"scope":"TABLE","table":{"databaseName":"app","schemaName":"public","tableName":{"evil":true}}}
              """,
              """
              {"scope":"TABLE","table":{"databaseName":"app","schemaName":"public","tableName":true}}
              """,
              // Overlong table identifiers (> 255 chars)
              "{\"scope\":\"TABLE\",\"table\":{\"databaseName\":\"app\",\"schemaName\":\"public\",\"tableName\":\""
                  + "t".repeat(256)
                  + "\"}}",
              "{\"scope\":\"TABLE\",\"table\":{\"databaseName\":\""
                  + "d".repeat(256)
                  + "\",\"schemaName\":\"public\",\"tableName\":\"kv_strings\"}}",
              "{\"scope\":\"TABLE\",\"table\":{\"databaseName\":\"app\",\"schemaName\":\""
                  + "s".repeat(256)
                  + "\",\"tableName\":\"kv_strings\"}}",
              // Overlong primaryKeyLiteral (> 8192 raw chars)
              "{\"scope\":\"PRIMARY_KEYS\",\"table\":{\"databaseName\":\"app\",\"schemaName\":\"public\",\"tableName\":\"kv_strings\"},\"primaryKeyLiterals\":[\""
                  + "k".repeat(8193)
                  + "\"]}",
              // Encoded primaryKeyLiteral exceeding H2 VARCHAR(8192) after PrimaryKeyTupleCodec Base64 encoding
              "{\"scope\":\"PRIMARY_KEYS\",\"table\":{\"databaseName\":\"app\",\"schemaName\":\"public\",\"tableName\":\"kv_strings\"},\"primaryKeyLiterals\":[\""
                  + "k".repeat(7000)
                  + "\"]}",
              // Multi-byte UTF-8 literal whose encoded tuple exceeds 8192 chars
              "{\"scope\":\"PRIMARY_KEYS\",\"table\":{\"databaseName\":\"app\",\"schemaName\":\"public\",\"tableName\":\"kv_strings\"},\"primaryKeyLiterals\":[\""
                  + "\u3042".repeat(2500)
                  + "\"]}");

      for (String body : invalidBodies) {
        SyntheticHttpExchange ex =
            new SyntheticHttpExchange(
                "POST", "/api/v1/requests", body, Map.of("Content-Type", "application/json"));
        apiHandler.handle(ex);
        assertThat(ex.statusCode)
            .as("Expected 400 for invalid payload (length=%d): %s -> response=%s",
                body.length(), body.substring(0, Math.min(160, body.length())), ex.responseText())
            .isEqualTo(400);
        assertThat(ex.responseText()).contains("\"error\":\"bad_request\"");
      }

      // Valid boundary lengths still succeed with 201.
      SyntheticHttpExchange okTable255 =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              "{\"scope\":\"TABLE\",\"table\":{\"databaseName\":\"app\",\"schemaName\":\"public\",\"tableName\":\""
                  + "t".repeat(255)
                  + "\"}}",
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(okTable255);
      assertThat(okTable255.statusCode).isEqualTo(201);

      SyntheticHttpExchange okPk =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              "{\"scope\":\"PRIMARY_KEYS\",\"table\":{\"databaseName\":\"app\",\"schemaName\":\"public\",\"tableName\":\"kv_strings\"},\"primaryKeyLiterals\":[\""
                  + "k".repeat(1000)
                  + "\"]}",
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(okPk);
      assertThat(okPk.statusCode).isEqualTo(201);
    }
  }

  @Test
  void eventsRecentAndTableEventsSerializePrimaryKeyAsStructuredJsonObjects() throws Exception {
    ObjectMapper jackson = new ObjectMapper();
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("events-pk-json"))) {
      TableId orders = new TableId("app", "public", "orders");
      TableId blobs = new TableId("app", "public", "blobs");
      TableId metrics = new TableId("app", "public", "metrics");
      InMemoryControlPlaneEventStore eventStore = new InMemoryControlPlaneEventStore(50);

      java.util.LinkedHashMap<String, Object> compositePk = new java.util.LinkedHashMap<>();
      compositePk.put("tenant", "acme");
      compositePk.put("id", 42L);
      eventStore.record(
          "streaming",
          List.of(
              new ChangeEvent(
                  orders,
                  OperationType.INSERT,
                  CaptureOrigin.LOG,
                  ImmutableRowImage.of(compositePk),
                  null,
                  ImmutableRowImage.of(compositePk),
                  new OpaqueSourcePosition("lsn-1"),
                  "tx-1",
                  null),
              new ChangeEvent(
                  blobs,
                  OperationType.INSERT,
                  CaptureOrigin.LOG,
                  ImmutableRowImage.of(Map.of("id", new byte[] {0x0A, 0x0B})),
                  null,
                  ImmutableRowImage.of(Map.of("id", new byte[] {0x0A, 0x0B})),
                  new OpaqueSourcePosition("lsn-2"),
                  "tx-2",
                  null),
              new ChangeEvent(
                  metrics,
                  OperationType.INSERT,
                  CaptureOrigin.LOG,
                  ImmutableRowImage.of(Map.of("score", Double.NaN)),
                  null,
                  ImmutableRowImage.of(Map.of("score", Double.NaN)),
                  new OpaqueSourcePosition("lsn-3"),
                  "tx-3",
                  null)));

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider(), eventStore);
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      SyntheticHttpExchange recentEx =
          new SyntheticHttpExchange("GET", "/api/v1/events/recent?limit=10", "", Map.of());
      apiHandler.handle(recentEx);
      assertThat(recentEx.statusCode).isEqualTo(200);
      JsonNode recentTree = jackson.readTree(recentEx.responseText());
      JsonNode pk0 = recentTree.path("events").get(0).path("primaryKey");
      JsonNode pk1 = recentTree.path("events").get(1).path("primaryKey");
      JsonNode pk2 = recentTree.path("events").get(2).path("primaryKey");

      assertThat(pk0.isObject()).isTrue();
      assertThat(pk0.path("tenant").asText()).isEqualTo("acme");
      assertThat(pk0.path("id").asLong()).isEqualTo(42L);
      assertThat(pk1.isObject()).isTrue();
      assertThat(pk1.path("id").asText()).isEqualTo("hex:0a0b");
      assertThat(pk2.isObject()).isTrue();
      assertThat(pk2.path("score").asText()).isEqualTo("NaN");
      assertThat(recentEx.responseText()).doesNotContain("[B@");

      SyntheticHttpExchange tableEx =
          new SyntheticHttpExchange("GET", "/api/v1/events/tables/app.public.blobs?limit=10", "", Map.of());
      apiHandler.handle(tableEx);
      assertThat(tableEx.statusCode).isEqualTo(200);
      JsonNode tableTree = jackson.readTree(tableEx.responseText());
      assertThat(tableTree.path("events").get(0).path("primaryKey").isObject()).isTrue();
      assertThat(tableTree.path("events").get(0).path("primaryKey").path("id").asText())
          .isEqualTo("hex:0a0b");
    }
  }

  @Test
  void getRouteDateTimeParseExceptionReturns500Not400WhileTemporalPostReturns400()
      throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("dtpe-scope"))) {
      TableId datetimeTable = new TableId("app", "public", "mysql_dt");
      TableId timestamptzTable = new TableId("app", "public", "pg_tstz");
      stateStore.schemas().saveContractSchema(
          TableSchema.create(
              datetimeTable,
              List.of(
                  new ColumnDefinition("ts", "datetime(6)", NeutralColumnType.TIMESTAMP, true, 1, false),
                  new ColumnDefinition("val", "varchar", NeutralColumnType.STRING, false, 0, true)),
              Instant.parse("2026-01-01T00:00:00Z")));
      stateStore.schemas().saveContractSchema(
          TableSchema.create(
              timestamptzTable,
              List.of(
                  new ColumnDefinition(
                      "ts", "timestamp with time zone", NeutralColumnType.TIMESTAMP, true, 1, false),
                  new ColumnDefinition("val", "varchar", NeutralColumnType.STRING, false, 0, true)),
              Instant.parse("2026-01-01T00:00:00Z")));

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      SyntheticHttpExchange badDatetime =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"mysql_dt"},"primaryKeyLiterals":["not-a-datetime"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(badDatetime);
      assertThat(badDatetime.statusCode).isEqualTo(400);

      SyntheticHttpExchange badTimestamptz =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"pg_tstz"},"primaryKeyLiterals":["not-a-tstz"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(badTimestamptz);
      assertThat(badTimestamptz.statusCode).isEqualTo(400);

      // Corrupt H2 TABLE_SCHEMA_CURRENT.REFRESHED_AT so GET /api/v1/runtime/schemas throws
      // DateTimeParseException; server-side state corruption must return 500, never 400.
      try (java.sql.Connection conn =
              java.sql.DriverManager.getConnection(
                  H2RuntimeStateStore.h2JdbcUrl(tempDir.resolve("dtpe-scope")));
          java.sql.Statement stmt = conn.createStatement()) {
        stmt.executeUpdate(
            "UPDATE TABLE_SCHEMA_CURRENT SET REFRESHED_AT = 'not-an-instant'");
      }
      SyntheticHttpExchange corruptedSchemas =
          new SyntheticHttpExchange("GET", "/api/v1/runtime/schemas", "", Map.of());
      apiHandler.handle(corruptedSchemas);
      assertThat(corruptedSchemas.statusCode).isEqualTo(500);
      assertThat(corruptedSchemas.responseText()).contains("\"error\":\"internal_error\"");
    }
  }

  @Test
  void unavailableRuntimeReturns503BeforeEncodedPkBoundsCheckEvenWhenStateStoreClosed()
      throws Exception {
    H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("unavail-503"));
    TableId kvStrings = new TableId("app", "public", "kv_strings");
    stateStore.schemas().saveContractSchema(
        TableSchema.create(
            kvStrings,
            List.of(
                new ColumnDefinition("id", "varchar", NeutralColumnType.STRING, true, 1, false),
                new ColumnDefinition("val", "varchar", NeutralColumnType.STRING, false, 0, true)),
            Instant.parse("2026-01-01T00:00:00Z")));

    RuntimeStatusProvider unavailable =
        () ->
            new RuntimeStatusProvider.RuntimeStatusSnapshot(
                "runtime", "postgres", "DOWN", false, "runtime unavailable");
    ControlPlaneQueryService queryService =
        new ControlPlaneQueryService(stateStore, unavailable);
    ControlPlaneCommandService commandService =
        new ControlPlaneCommandService(
            stateStore,
            unavailable,
            (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));
    ControlPlaneHttpServer server =
        new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
    HttpHandler apiHandler = extractApiHandler(server);

    try {
      // With runtime unavailable, a 7000-char literal that passes raw shape validation must
      // return 503 service_unavailable rather than querying H2 and failing with 400.
      SyntheticHttpExchange ex7000 =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              "{\"scope\":\"PRIMARY_KEYS\",\"table\":{\"databaseName\":\"app\",\"schemaName\":\"public\",\"tableName\":\"kv_strings\"},\"primaryKeyLiterals\":[\""
                  + "k".repeat(7000)
                  + "\"]}",
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(ex7000);
      assertThat(ex7000.statusCode).isEqualTo(503);
      assertThat(ex7000.responseText()).contains("\"error\":\"service_unavailable\"");

      // Even after closing the H2 state store while runtime is unavailable, POST must return 503
      // instead of 500 from touching the closed state store inside validateEncodedPrimaryKeyBounds.
      stateStore.close();
      SyntheticHttpExchange exClosed =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"kv_strings"},"primaryKeyLiterals":["abc"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(exClosed);
      assertThat(exClosed.statusCode).isEqualTo(503);
      assertThat(exClosed.responseText()).contains("\"error\":\"service_unavailable\"");
    } finally {
      stateStore.close();
    }
  }

  @Test
  void scientificNotationDecimalPkLiteralAndInvalidUtf8PathsAndHugeContentLengthHandledCleanly()
      throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("edge-cases"))) {
      TableId decimals = new TableId("app", "public", "decimals");
      stateStore.schemas().saveContractSchema(
          TableSchema.create(
              decimals,
              List.of(
                  new ColumnDefinition("amount", "decimal(38,4)", NeutralColumnType.DECIMAL, true, 1, false),
                  new ColumnDefinition("val", "varchar", NeutralColumnType.STRING, false, 0, true)),
              Instant.parse("2026-01-01T00:00:00Z")));
      stateStore.dumpRequests().upsert(new DumpRequest("req 1", DumpScope.ALL_TABLES, null, List.of()));

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, tableId, pks) -> stateStore.dumpRequests().createGenerated(scope, tableId, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      // Scientific-notation decimal literal expanding past 65,535 UTF-8 bytes must return 400, not 500.
      SyntheticHttpExchange exp70000 =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"decimals"},"primaryKeyLiterals":["1E+70000"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(exp70000);
      assertThat(exp70000.statusCode).isEqualTo(400);
      assertThat(exp70000.responseText()).contains("\"error\":\"bad_request\"");

      // Scientific-notation decimal expanding to 7001 chars (under raw limit, over Base64 storage
      // limit of 8192 chars) must also return 400 upfront rather than H2 DataException 500.
      SyntheticHttpExchange exp7000 =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"decimals"},"primaryKeyLiterals":["1E+7000"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(exp7000);
      assertThat(exp7000.statusCode).isEqualTo(400);
      assertThat(exp7000.responseText()).contains("\"error\":\"bad_request\"");

      // %20 in path segment decodes to space cleanly.
      SyntheticHttpExchange spaceReq =
          new SyntheticHttpExchange("GET", "/api/v1/requests/req%201", "", Map.of());
      apiHandler.handle(spaceReq);
      assertThat(spaceReq.statusCode).isEqualTo(200);
      assertThat(spaceReq.responseText()).contains("\"requestId\":\"req 1\"");

      // Invalid UTF-8 byte sequences in path segments (%FF, overlong %C0%AF) return 400, not 404/U+FFFD.
      SyntheticHttpExchange badUtf8 =
          new SyntheticHttpExchange("GET", "/api/v1/requests/req%FF", "", Map.of());
      apiHandler.handle(badUtf8);
      assertThat(badUtf8.statusCode).isEqualTo(400);
      assertThat(badUtf8.responseText()).contains("\"error\":\"bad_request\"");

      SyntheticHttpExchange overlongUtf8 =
          new SyntheticHttpExchange("GET", "/api/v1/requests/req%C0%AF", "", Map.of());
      apiHandler.handle(overlongUtf8);
      assertThat(overlongUtf8.statusCode).isEqualTo(400);
      assertThat(overlongUtf8.responseText()).contains("\"error\":\"bad_request\"");

      // Content-Length > Integer.MAX_VALUE fast-rejects with 413 before reading the body.
      SyntheticHttpExchange hugeCl =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              "{\"scope\":\"ALL_TABLES\"}",
              Map.of("Content-Type", "application/json", "Content-Length", "9999999999"));
      apiHandler.handle(hugeCl);
      assertThat(hugeCl.statusCode).isEqualTo(413);
      assertThat(hugeCl.responseText()).contains("\"error\":\"request_too_large\"");
    }
  }

  @Test
  void runtimeStatusAndRequestsEndpointsSerializeActiveWindowWhenChunkIsOpen() throws Exception {
    ObjectMapper jackson = new ObjectMapper();
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("http-active-win"))) {
      TableId tableId = new TableId("app", "public", "orders");
      TableSchema schema =
          TableSchema.create(
              tableId,
              List.of(
                  new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, 1, false),
                  new ColumnDefinition("name", "varchar", NeutralColumnType.STRING, false, 0, true)),
              Instant.parse("2026-04-01T00:00:00Z"));
      stateStore.schemas().saveContractSchema(schema);
      DumpRequest req = new DumpRequest("77", DumpScope.TABLE, tableId, List.of());
      stateStore.dumpRequests().upsert(req);
      stateStore.dumpRequests().saveStatus(DumpRequestStatus.active(req));
      Chunk chunk =
          Chunk.fromMapRows(
              "77",
              tableId.displayName(),
              schema,
              null,
              List.of(Map.of("id", 5L, "name", "n5")),
              "5",
              false);
      DumpTableProgress activeProgress =
          DumpTableProgress.initial("77", tableId.displayName(), schema.fingerprint())
              .captureRequestUpperBound(schema, "20")
              .beginChunk(
                  chunk,
                  new WatermarkWindow(new WatermarkToken("lw-http"), new WatermarkToken("hw-http")));
      stateStore.dumpProgress().save(activeProgress);

      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, t, pks) -> stateStore.dumpRequests().createGenerated(scope, t, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      SyntheticHttpExchange statusEx =
          new SyntheticHttpExchange("GET", "/api/v1/runtime/status", "", Map.of());
      apiHandler.handle(statusEx);
      assertThat(statusEx.statusCode).isEqualTo(200);
      JsonNode statusTree = jackson.readTree(statusEx.responseText());
      JsonNode activeReqWindow = statusTree.path("requests").path("activeRequestWindow");
      assertThat(activeReqWindow.isObject()).isTrue();
      assertThat(activeReqWindow.path("table").asText()).isEqualTo(tableId.displayName());
      assertThat(activeReqWindow.path("lowWatermark").asText()).isEqualTo("lw-http");
      assertThat(activeReqWindow.path("highWatermark").asText()).isEqualTo("hw-http");
      assertThat(activeReqWindow.path("chunkActive").asBoolean()).isTrue();

      SyntheticHttpExchange requestsEx =
          new SyntheticHttpExchange("GET", "/api/v1/requests", "", Map.of());
      apiHandler.handle(requestsEx);
      assertThat(requestsEx.statusCode).isEqualTo(200);
      JsonNode reqTree = jackson.readTree(requestsEx.responseText());
      assertThat(reqTree.path("requests").get(0).path("activeWindow")).isEqualTo(activeReqWindow);

      stateStore.dumpProgress().save(activeProgress.completeChunk(chunk));
      SyntheticHttpExchange idleStatusEx =
          new SyntheticHttpExchange("GET", "/api/v1/runtime/status", "", Map.of());
      apiHandler.handle(idleStatusEx);
      assertThat(idleStatusEx.statusCode).isEqualTo(200);
      assertThat(
              jackson
                  .readTree(idleStatusEx.responseText())
                  .path("requests")
                  .path("activeRequestWindow")
                  .isNull())
          .isTrue();
    }
  }

  @Test
  void tapStreamChecksMethodBeforeNotEnabledAndSuppressesErrorResponseAfterHeadersSent()
      throws Exception {
    try (H2RuntimeStateStore stateStore =
        new H2RuntimeStateStore(tempDir.resolve("tap-method-and-post-headers"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, t, pks) -> stateStore.dumpRequests().createGenerated(scope, t, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      // Non-GET on /api/v1/tap/stream returns 405 with Allow: GET even when tap is detached.
      for (String method : List.of("POST", "PUT", "DELETE")) {
        SyntheticHttpExchange wrongMethod =
            new SyntheticHttpExchange(method, "/api/v1/tap/stream", "", Map.of());
        apiHandler.handle(wrongMethod);
        assertThat(wrongMethod.statusCode).isEqualTo(405);
        assertThat(wrongMethod.responseHeaders.getFirst("Allow")).isEqualTo("GET");
        assertThat(wrongMethod.responseText()).contains("\"error\":\"method_not_allowed\"");
      }

      // GET on /api/v1/tap/stream when tap is detached returns 503 tap_not_enabled.
      SyntheticHttpExchange getDetached =
          new SyntheticHttpExchange("GET", "/api/v1/tap/stream", "", Map.of());
      apiHandler.handle(getDetached);
      assertThat(getDetached.statusCode).isEqualTo(503);
      assertThat(getDetached.responseText()).contains("\"error\":\"tap_not_enabled\"");

      // Post-headers RuntimeException must not attempt a second sendResponseHeaders call.
      OutputStream throwingAfterHeadersOut =
          new OutputStream() {
            @Override
            public void write(int b) {
              throw new IllegalStateException("simulated mid-stream failure after headers");
            }
          };
      AtomicInteger sendHeadersCalls = new AtomicInteger();
      SyntheticHttpExchange strictExchange =
          new SyntheticHttpExchange(
              "GET", "/api/v1/runtime/health", "", Map.of(), throwingAfterHeadersOut, null) {
            @Override
            public void sendResponseHeaders(int rCode, long responseLength)
                throws java.io.IOException {
              if (sendHeadersCalls.incrementAndGet() > 1) {
                throw new java.io.IOException("headers already sent");
              }
              super.sendResponseHeaders(rCode, responseLength);
            }
          };

      apiHandler.handle(strictExchange);
      assertThat(sendHeadersCalls.get()).isEqualTo(1);
      assertThat(strictExchange.statusCode).isEqualTo(200);
      assertThat(strictExchange.awaitClosed(1, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void enforcesJsonContentTypeOriginSecFetchSiteAndLoopbackHostGuards() throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("csrf-host"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, t, pks) -> stateStore.dumpRequests().createGenerated(scope, t, pks));
      ControlPlaneHttpServer loopbackServer =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler loopbackHandler = extractApiHandler(loopbackServer);

      // POST /api/v1/requests without Content-Type or with non-JSON Content-Type -> 415.
      for (Map<String, String> headers :
          List.of(
              Map.<String, String>of(),
              Map.of("Content-Type", "text/plain"),
              Map.of("Content-Type", "text/plain; charset=utf-8"),
              Map.of("Content-Type", "application/x-www-form-urlencoded"),
              Map.of("Content-Type", "multipart/form-data; boundary=abc"))) {
        SyntheticHttpExchange ex =
            new SyntheticHttpExchange(
                "POST", "/api/v1/requests", "{\"scope\":\"ALL_TABLES\"}", headers);
        loopbackHandler.handle(ex);
        assertThat(ex.statusCode)
            .as("Expected 415 for headers=%s, got %s", headers, ex.responseText())
            .isEqualTo(415);
        assertThat(ex.responseText()).contains("\"error\":\"unsupported_media_type\"");
      }

      // Case-insensitive application/json with optional charset parameter -> 201.
      SyntheticHttpExchange okCharset =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              "{\"scope\":\"ALL_TABLES\"}",
              Map.of("Content-Type", "Application/JSON; charset=utf-8"));
      loopbackHandler.handle(okCharset);
      assertThat(okCharset.statusCode).isEqualTo(201);

      // Foreign Origin or Sec-Fetch-Site: cross-site -> 403 on GET, POST, and tap stream.
      List<Map<String, String>> foreignHeaderSets =
          List.of(
              Map.of("Host", "127.0.0.1:8085", "Origin", "http://evil.example"),
              Map.of("Host", "127.0.0.1:8085", "Origin", "http://127.0.0.1:3000"),
              Map.of("Host", "127.0.0.1:8085", "Origin", "http://localhost:8085"),
              Map.of("Host", "127.0.0.1:8085", "Origin", "https://127.0.0.1:9443"),
              Map.of("Host", "127.0.0.1:8085", "Origin", "https://evil.example"),
              Map.of("Host", "localhost:80", "Origin", "https://localhost"),
              Map.of("Host", "127.0.0.1:8085", "Origin", "null"),
              Map.of("Origin", "http://127.0.0.1:8085"),
              Map.of("Host", "127.0.0.1:8085", "Sec-Fetch-Site", "cross-site"));
      for (Map<String, String> headers : foreignHeaderSets) {
        SyntheticHttpExchange getEx =
            new SyntheticHttpExchange("GET", "/api/v1/runtime/health", "", headers);
        loopbackHandler.handle(getEx);
        assertThat(getEx.statusCode)
            .as("Expected 403 GET for headers=%s", headers)
            .isEqualTo(403);
        assertThat(getEx.responseText()).contains("\"error\":\"forbidden\"");

        java.util.LinkedHashMap<String, String> postHeaders = new java.util.LinkedHashMap<>(headers);
        postHeaders.put("Content-Type", "application/json");
        SyntheticHttpExchange postEx =
            new SyntheticHttpExchange(
                "POST", "/api/v1/requests", "{\"scope\":\"ALL_TABLES\"}", postHeaders);
        loopbackHandler.handle(postEx);
        assertThat(postEx.statusCode)
            .as("Expected 403 POST for headers=%s", postHeaders)
            .isEqualTo(403);
        assertThat(postEx.responseText()).contains("\"error\":\"forbidden\"");

        SyntheticHttpExchange tapEx =
            new SyntheticHttpExchange("GET", "/api/v1/tap/stream", "", headers);
        loopbackHandler.handle(tapEx);
        assertThat(tapEx.statusCode)
            .as("Expected 403 tap stream for headers=%s", headers)
            .isEqualTo(403);
      }

      // Same-origin Origin + loopback Host -> allowed.
      for (Map<String, String> headers :
          List.of(
              Map.of("Host", "127.0.0.1:8085", "Origin", "http://127.0.0.1:8085"),
              Map.of("Host", "localhost:8085", "Origin", "http://localhost:8085"),
              Map.of("Host", "[::1]:8085", "Origin", "http://[::1]:8085"),
              Map.of("Host", "127.0.0.1", "Origin", "http://127.0.0.1"),
              Map.of("Host", "localhost", "Sec-Fetch-Site", "same-origin"),
              Map.of("Host", "localhost", "Origin", "https://localhost"),
              Map.of("Host", "[::1]"))) {
        SyntheticHttpExchange okGet =
            new SyntheticHttpExchange("GET", "/api/v1/runtime/health", "", headers);
        loopbackHandler.handle(okGet);
        assertThat(okGet.statusCode)
            .as("Expected 200 for same-origin loopback headers=%s", headers)
            .isEqualTo(200);
      }

      // DNS-rebinding Host headers rejected with 403 when allowNonLoopback=false.
      for (String badHost :
          List.of(
              "evil.example",
              "evil.example:8085",
              "127.0.0.1.evil.example:8085",
              "localhost.evil.example:8085",
              "192.168.1.10:8085",
              "127.0.0.1:abc",
              "127.0.0.1:70000",
              "[::2]:8085")) {
        SyntheticHttpExchange rebindEx =
            new SyntheticHttpExchange(
                "GET", "/api/v1/runtime/health", "", Map.of("Host", badHost));
        loopbackHandler.handle(rebindEx);
        assertThat(rebindEx.statusCode)
            .as("Expected 403 for DNS-rebinding Host=%s", badHost)
            .isEqualTo(403);
        assertThat(rebindEx.responseText()).contains("\"error\":\"forbidden\"");
      }

      // allowNonLoopback=true keeps the DNS-rebinding guard: loopback names, IP literals, and
      // names listed in allowed-hosts pass; any other DNS name is rejected with 403.
      ControlPlaneHttpServer nonLoopbackServer =
          new ControlPlaneHttpServer(
              queryService,
              commandService,
              "0.0.0.0",
              0,
              true,
              List.of("DBLog.Internal", "proxy.example:443"),
              2,
              4,
              65536);
      HttpHandler nonLoopbackHandler = extractApiHandler(nonLoopbackServer);

      for (String acceptedHost :
          List.of(
              "127.0.0.1:8085",
              "localhost:8085",
              "[::1]:8085",
              "172.18.0.5:8085",
              "10.0.0.7",
              "[fd00::5]:8085",
              "dblog.internal:8085",
              "DBLOG.INTERNAL",
              "proxy.example")) {
        SyntheticHttpExchange accepted =
            new SyntheticHttpExchange(
                "GET", "/api/v1/runtime/health", "", Map.of("Host", acceptedHost));
        nonLoopbackHandler.handle(accepted);
        assertThat(accepted.statusCode)
            .as("Expected 200 with allowNonLoopback=true for Host=%s", acceptedHost)
            .isEqualTo(200);
      }

      for (String rebindHost :
          List.of(
              "evil.example:8085",
              "evil.example",
              "dblog.internal.evil.example:8085",
              "127.0.0.1.evil.example:8085",
              "1.2.3.4.evil.example",
              "256.1.1.1:8085",
              "[dblog.internal]:8085")) {
        SyntheticHttpExchange rebindGet =
            new SyntheticHttpExchange(
                "GET", "/api/v1/runtime/health", "", Map.of("Host", rebindHost));
        nonLoopbackHandler.handle(rebindGet);
        assertThat(rebindGet.statusCode)
            .as("Expected 403 rebinding GET with allowNonLoopback=true for Host=%s", rebindHost)
            .isEqualTo(403);
        assertThat(rebindGet.responseText()).contains("\"error\":\"forbidden\"");

        SyntheticHttpExchange rebindPost =
            new SyntheticHttpExchange(
                "POST",
                "/api/v1/requests",
                "{\"scope\":\"ALL_TABLES\"}",
                Map.of("Host", rebindHost, "Content-Type", "application/json"));
        nonLoopbackHandler.handle(rebindPost);
        assertThat(rebindPost.statusCode)
            .as("Expected 403 rebinding POST with allowNonLoopback=true for Host=%s", rebindHost)
            .isEqualTo(403);
      }

      SyntheticHttpExchange blockedRemoteOrigin =
          new SyntheticHttpExchange(
              "GET",
              "/api/v1/runtime/health",
              "",
              Map.of("Host", "dblog.internal:8085", "Origin", "http://evil.example"));
      nonLoopbackHandler.handle(blockedRemoteOrigin);
      assertThat(blockedRemoteOrigin.statusCode).isEqualTo(403);

      // Same-origin browser request through a TLS-terminating proxy that forwards the Host.
      for (Map<String, String> headers :
          List.of(
              Map.of("Host", "proxy.example", "Origin", "https://proxy.example"),
              Map.of("Host", "proxy.example:8443", "Origin", "https://proxy.example:8443"))) {
        SyntheticHttpExchange proxied =
            new SyntheticHttpExchange("GET", "/api/v1/runtime/health", "", headers);
        nonLoopbackHandler.handle(proxied);
        assertThat(proxied.statusCode)
            .as("Expected 200 for same-origin https through a proxy, headers=%s", headers)
            .isEqualTo(200);
      }
      for (Map<String, String> headers :
          List.of(
              Map.of("Host", "proxy.example", "Origin", "https://evil.example"),
              Map.of("Host", "proxy.example", "Origin", "https://proxy.example:9443"),
              Map.of("Host", "proxy.example:80", "Origin", "https://proxy.example"),
              Map.of("Host", "evil.example", "Origin", "https://evil.example"))) {
        SyntheticHttpExchange foreign =
            new SyntheticHttpExchange("GET", "/api/v1/runtime/health", "", headers);
        nonLoopbackHandler.handle(foreign);
        assertThat(foreign.statusCode)
            .as("Expected 403 for foreign https origin, headers=%s", headers)
            .isEqualTo(403);
      }
    }
  }

  @Test
  void postPrimaryKeysForUnknownTableReturns400SynchronouslyWithoutPersistingRequest()
      throws Exception {
    try (H2RuntimeStateStore stateStore = new H2RuntimeStateStore(tempDir.resolve("unknown-pk"))) {
      ControlPlaneQueryService queryService =
          new ControlPlaneQueryService(stateStore, readyStatusProvider());
      ControlPlaneCommandService commandService =
          new ControlPlaneCommandService(
              stateStore,
              readyStatusProvider(),
              (scope, t, pks) -> stateStore.dumpRequests().createGenerated(scope, t, pks));
      ControlPlaneHttpServer server =
          new ControlPlaneHttpServer(queryService, commandService, "127.0.0.1", 0);
      HttpHandler apiHandler = extractApiHandler(server);

      SyntheticHttpExchange unknownPk =
          new SyntheticHttpExchange(
              "POST",
              "/api/v1/requests",
              """
              {"scope":"PRIMARY_KEYS","table":{"databaseName":"app","schemaName":"public","tableName":"missing_table"},"primaryKeyLiterals":["42"]}
              """,
              Map.of("Content-Type", "application/json"));
      apiHandler.handle(unknownPk);

      assertThat(unknownPk.statusCode).isEqualTo(400);
      assertThat(unknownPk.responseText())
          .contains("\"error\":\"bad_request\"")
          .contains("missing_table");
      assertThat(stateStore.dumpRequests().loadAll()).isEmpty();
    }
  }

  static HttpHandler extractApiHandler(ControlPlaneHttpServer server) throws Exception {
    Class<?> inner =
        Class.forName("io.github.aandreakis.dblog.controlplane.http.ControlPlaneHttpServer$ApiHandler");
    Constructor<?> ctor = inner.getDeclaredConstructor(ControlPlaneHttpServer.class);
    ctor.setAccessible(true);
    return (HttpHandler) ctor.newInstance(server);
  }

  static RuntimeStatusProvider readyStatusProvider() {
    return () ->
        new RuntimeStatusProvider.RuntimeStatusSnapshot(
            "runtime", "postgres", "UP", true, "ready");
  }

  static class SyntheticHttpExchange extends HttpExchange {
    private final String method;
    private final URI uri;
    private final Headers requestHeaders = new Headers();
    private final Headers responseHeaders = new Headers();
    private final InputStream requestBody;
    private final ByteArrayOutputStream responseBody = new ByteArrayOutputStream();
    private final OutputStream customResponseOut;
    private final CountDownLatch headersSentLatch;
    private final CountDownLatch closedLatch = new CountDownLatch(1);
    volatile int statusCode = -1;

    SyntheticHttpExchange(String method, String rawUri, String body, Map<String, String> headers) {
      this(method, rawUri, body, headers, null, null);
    }

    SyntheticHttpExchange(
        String method,
        String rawUri,
        String body,
        Map<String, String> headers,
        OutputStream customResponseOut,
        CountDownLatch headersSentLatch) {
      this.method = method;
      this.uri = URI.create(rawUri);
      headers.forEach(this.requestHeaders::set);
      this.requestBody = new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8));
      this.customResponseOut = customResponseOut;
      this.headersSentLatch = headersSentLatch;
    }

    boolean awaitClosed(long timeout, TimeUnit unit) throws InterruptedException {
      return closedLatch.await(timeout, unit);
    }

    String responseText() {
      return responseBody.toString(StandardCharsets.UTF_8);
    }

    @Override
    public Headers getRequestHeaders() {
      return requestHeaders;
    }

    @Override
    public Headers getResponseHeaders() {
      return responseHeaders;
    }

    @Override
    public URI getRequestURI() {
      return uri;
    }

    @Override
    public String getRequestMethod() {
      return method;
    }

    @Override
    public HttpContext getHttpContext() {
      return null;
    }

    @Override
    public void close() {
      closedLatch.countDown();
    }

    @Override
    public InputStream getRequestBody() {
      return requestBody;
    }

    @Override
    public OutputStream getResponseBody() {
      return customResponseOut != null ? customResponseOut : responseBody;
    }

    @Override
    public void sendResponseHeaders(int rCode, long responseLength) throws java.io.IOException {
      this.statusCode = rCode;
      if (headersSentLatch != null) {
        headersSentLatch.countDown();
      }
    }

    @Override
    public InetSocketAddress getRemoteAddress() {
      return new InetSocketAddress("127.0.0.1", 12345);
    }

    @Override
    public int getResponseCode() {
      return statusCode;
    }

    @Override
    public InetSocketAddress getLocalAddress() {
      return new InetSocketAddress("127.0.0.1", 8080);
    }

    @Override
    public String getProtocol() {
      return "HTTP/1.1";
    }

    @Override
    public Object getAttribute(String name) {
      return null;
    }

    @Override
    public void setAttribute(String name, Object value) {}

    @Override
    public void setStreams(InputStream i, OutputStream o) {}

    @Override
    public HttpPrincipal getPrincipal() {
      return null;
    }
  }
}
