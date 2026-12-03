package io.github.aandreakis.dblog.controlplane.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.github.aandreakis.dblog.controlplane.service.ControlPlaneCommandService;
import io.github.aandreakis.dblog.controlplane.service.ControlPlaneQueryService;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.request.DumpRequest;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTupleCodec;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyValue;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.state.api.DumpRequestNotFoundException;
import io.github.aandreakis.dblog.tap.TapHttpHandler;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public final class ControlPlaneHttpServer {
  private static final org.slf4j.Logger log =
      org.slf4j.LoggerFactory.getLogger(ControlPlaneHttpServer.class);
  private static final int DEFAULT_EXECUTOR_MAX_THREADS = 8;
  private static final int DEFAULT_EXECUTOR_QUEUE_CAPACITY = 64;
  private static final int DEFAULT_MAX_REQUEST_BODY_BYTES = 1_048_576;
  private static final int TAP_EXECUTOR_MAX_THREADS = 2;
  private static final int TAP_EXECUTOR_QUEUE_CAPACITY = 8;
  private static final int MAX_TABLE_IDENTIFIER_LENGTH = 255;
  private static final int MAX_PRIMARY_KEY_LITERAL_LENGTH = 8192;

  private final ControlPlaneQueryService queryService;
  private final ControlPlaneCommandService commandService;
  private final String host;
  private final int port;
  private final boolean allowNonLoopback;
  private final Set<String> allowedHosts;
  private final int executorMaxThreads;
  private final int executorQueueCapacity;
  private final int maxRequestBodyBytes;

  private volatile HttpServer server;
  private volatile ThreadPoolExecutor dispatchExecutor;
  private volatile ThreadPoolExecutor executor;
  private volatile ThreadPoolExecutor tapExecutor;
  private volatile HttpHandler dispatchHandler;
  private volatile int boundPort = -1;
  private volatile TapHttpHandler tapHttpHandler;

  public ControlPlaneHttpServer(
      ControlPlaneQueryService queryService,
      ControlPlaneCommandService commandService,
      String host,
      int port) {
    this(
        queryService,
        commandService,
        host,
        port,
        false,
        DEFAULT_EXECUTOR_MAX_THREADS,
        DEFAULT_EXECUTOR_QUEUE_CAPACITY,
        DEFAULT_MAX_REQUEST_BODY_BYTES);
  }

  public ControlPlaneHttpServer(
      ControlPlaneQueryService queryService,
      ControlPlaneCommandService commandService,
      String host,
      int port,
      boolean allowNonLoopback,
      int executorMaxThreads,
      int executorQueueCapacity,
      int maxRequestBodyBytes) {
    this(
        queryService,
        commandService,
        host,
        port,
        allowNonLoopback,
        List.of(),
        executorMaxThreads,
        executorQueueCapacity,
        maxRequestBodyBytes);
  }

  /**
   * @param allowedHosts DNS names accepted in the {@code Host} header when {@code
   *     allowNonLoopback} is true, in addition to loopback names and IP literals. Matched
   *     case-insensitively; a port in an entry or in the request is ignored. Every other DNS name
   *     is rejected, which blocks DNS rebinding against a published non-loopback listener.
   */
  public ControlPlaneHttpServer(
      ControlPlaneQueryService queryService,
      ControlPlaneCommandService commandService,
      String host,
      int port,
      boolean allowNonLoopback,
      List<String> allowedHosts,
      int executorMaxThreads,
      int executorQueueCapacity,
      int maxRequestBodyBytes) {
    this.queryService = Objects.requireNonNull(queryService, "queryService");
    this.commandService = Objects.requireNonNull(commandService, "commandService");
    this.host = Objects.requireNonNull(host, "host");
    this.port = port;
    this.allowNonLoopback = allowNonLoopback;
    this.allowedHosts = normalizeAllowedHosts(allowedHosts);
    if (executorMaxThreads <= 0) {
      throw new IllegalArgumentException("executorMaxThreads must be > 0");
    }
    if (executorQueueCapacity <= 0) {
      throw new IllegalArgumentException("executorQueueCapacity must be > 0");
    }
    if (maxRequestBodyBytes <= 0) {
      throw new IllegalArgumentException("maxRequestBodyBytes must be > 0");
    }
    this.executorMaxThreads = executorMaxThreads;
    this.executorQueueCapacity = executorQueueCapacity;
    this.maxRequestBodyBytes = maxRequestBodyBytes;
  }

  public ControlPlaneQueryService queryService() {
    return queryService;
  }

  public ControlPlaneCommandService commandService() {
    return commandService;
  }

  public synchronized void start() {
    if (server != null) {
      return;
    }
    enforceLoopbackPolicy();
    ThreadPoolExecutor localDispatchExecutor = null;
    ThreadPoolExecutor localWorkExecutor = null;
    ThreadPoolExecutor localTapExecutor = null;
    HttpServer localServer = null;
    try {
      localServer = HttpServer.create(new InetSocketAddress(host, port), 0);
      localWorkExecutor =
          newBoundedAbortExecutor(
              executorMaxThreads, executorQueueCapacity, "dblog-controlplane-http-");
      localDispatchExecutor =
          newBoundedAbortExecutor(
              Math.max(2, executorMaxThreads),
              Math.max(DEFAULT_EXECUTOR_QUEUE_CAPACITY, executorQueueCapacity),
              "dblog-controlplane-dispatch-");
      localTapExecutor =
          newBoundedAbortExecutor(
              TAP_EXECUTOR_MAX_THREADS, TAP_EXECUTOR_QUEUE_CAPACITY, "dblog-controlplane-tap-");

      HttpHandler localDispatchHandler =
          new DispatchingHandler(new ApiHandler(), localWorkExecutor, localTapExecutor);
      localServer.createContext("/api/v1", localDispatchHandler);
      localServer.setExecutor(localDispatchExecutor);
      localServer.start();
      this.server = localServer;
      this.dispatchExecutor = localDispatchExecutor;
      this.executor = localWorkExecutor;
      this.tapExecutor = localTapExecutor;
      this.dispatchHandler = localDispatchHandler;
      this.boundPort = localServer.getAddress().getPort();
    } catch (IOException | RuntimeException e) {
      if (localServer != null) {
        localServer.stop(0);
      }
      shutdownExecutor(localDispatchExecutor);
      shutdownExecutor(localWorkExecutor);
      shutdownExecutor(localTapExecutor);
      if (e instanceof IOException ioe) {
        throw new IllegalStateException("failed to start control-plane HTTP server", ioe);
      }
      throw (RuntimeException) e;
    }
  }

  public synchronized void stop() {
    HttpServer localServer = server;
    if (localServer != null) {
      localServer.stop(0);
    }
    shutdownExecutor(dispatchExecutor);
    TapHttpHandler localTap = tapHttpHandler;
    if (localTap != null) {
      localTap.stopAll();
    }
    shutdownExecutor(executor);
    shutdownExecutor(tapExecutor);
    server = null;
    dispatchExecutor = null;
    executor = null;
    tapExecutor = null;
    dispatchHandler = null;
    boundPort = -1;
  }

  HttpHandler dispatchHandler() {
    return dispatchHandler;
  }

  private static ThreadPoolExecutor newBoundedAbortExecutor(
      int maxThreads, int queueCapacity, String threadNamePrefix) {
    ThreadPoolExecutor pool =
        new ThreadPoolExecutor(
            maxThreads,
            maxThreads,
            60L,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(queueCapacity),
            Thread.ofPlatform().name(threadNamePrefix, 0).factory(),
            new ThreadPoolExecutor.AbortPolicy());
    pool.allowCoreThreadTimeOut(true);
    return pool;
  }

  private static void shutdownExecutor(ExecutorService pool) {
    if (pool != null) {
      pool.shutdownNow();
    }
  }

  /**
   * Attaches the educational observability tap to the control-plane HTTP server. Must be called
   * before {@link #start()}. Passing {@code null} detaches a previously attached handler.
   */
  public synchronized void attachTap(TapHttpHandler handler) {
    if (server != null) {
      throw new IllegalStateException("attach tap before start()");
    }
    this.tapHttpHandler = handler;
  }

  public int boundPort() {
    return boundPort;
  }

  /**
   * Refuses to bind a non-loopback address unless {@code dblog.control-plane.allow-non-loopback=true}
   * is set explicitly. The control plane does not authenticate callers; exposing it on a
   * non-loopback interface without operator intent is a known footgun. Containerized deployments
   * that rely on Docker port-publishing for host-side isolation must set the opt-in.
   */
  private void enforceLoopbackPolicy() {
    InetAddress resolved;
    try {
      resolved = InetAddress.getByName(host);
    } catch (UnknownHostException ex) {
      throw new IllegalStateException(
          "control plane host '"
              + host
              + "' could not be resolved. Set dblog.control-plane.host to a loopback address"
              + " (127.0.0.1, localhost, or ::1) or a literal address of an interface on this"
              + " host.",
          ex);
    }
    if (resolved.isLoopbackAddress()) {
      return;
    }
    if (allowNonLoopback) {
      log.warn(
          "control plane binding non-loopback host={} port={} — authentication is NOT performed;"
              + " only the enclosing container or network layer controls access",
          host,
          port);
      return;
    }
    throw new IllegalStateException(
        "control plane host '"
            + host
            + "' is not a loopback address. The control plane does not authenticate callers and"
            + " must not be exposed to the network without explicit opt-in. Set"
            + " dblog.control-plane.allow-non-loopback=true to bind non-loopback (intended for"
            + " containerized deployments that rely on external port publishing for isolation),"
            + " or change dblog.control-plane.host to a loopback address.");
  }

  /**
   * Non-blocking request admission handler mounted on {@link HttpServer}. Offloads actual
   * request execution to the bounded worker pool (or dedicated tap streaming pool) with
   * {@link ThreadPoolExecutor.AbortPolicy}, returning HTTP {@code 503 Service Unavailable}
   * immediately on saturation instead of stalling the NIO dispatcher thread.
   */
  private final class DispatchingHandler implements HttpHandler {
    private final ApiHandler apiHandler;
    private final ThreadPoolExecutor workExecutor;
    private final ThreadPoolExecutor tapStreamExecutor;

    private DispatchingHandler(
        ApiHandler apiHandler,
        ThreadPoolExecutor workExecutor,
        ThreadPoolExecutor tapStreamExecutor) {
      this.apiHandler = apiHandler;
      this.workExecutor = workExecutor;
      this.tapStreamExecutor = tapStreamExecutor;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
      String rawPath = normalizeRoutePath(exchange.getRequestURI().getRawPath());
      boolean isTapStream =
          "/api/v1/tap/stream".equals(rawPath)
              && "GET".equalsIgnoreCase(exchange.getRequestMethod())
              && tapHttpHandler != null;
      ThreadPoolExecutor targetExecutor = isTapStream ? tapStreamExecutor : workExecutor;
      try {
        targetExecutor.execute(
            () -> {
              try {
                apiHandler.handle(exchange);
              } catch (IOException ioe) {
                log.debug("control-plane HTTP response I/O failure: {}", ioe.getMessage());
              }
            });
      } catch (RejectedExecutionException rejected) {
        try {
          exchange.getResponseHeaders().set("Retry-After", "1");
          exchange.getResponseHeaders().set("Connection", "close");
          writeError(
              exchange,
              503,
              "service_unavailable",
              "Control plane server is busy; retry shortly",
              null);
        } catch (IOException ioe) {
          log.debug("failed writing 503 overload response: {}", ioe.getMessage());
        } finally {
          exchange.close();
        }
      }
    }
  }

  private final class ApiHandler implements HttpHandler {
    @Override
    public void handle(HttpExchange exchange) throws IOException {
      try {
        enforceBrowserAndHostGuards(exchange);
        URI requestUri = exchange.getRequestURI();
        String rawPath = normalizeRoutePath(requestUri.getRawPath());
        String path = rawPath == null ? "" : rawPath;
        Map<String, String> query = parseQuery(requestUri);

        if (path.equals("/api/v1/tap/stream")) {
          requireMethod(exchange, "GET");
          TapHttpHandler handler = tapHttpHandler;
          if (handler == null) {
            writeJson(
                exchange,
                503,
                Map.of(
                    "error",
                    "tap_not_enabled",
                    "message",
                    "The educational observability tap is not enabled on this runtime (set"
                        + " dblog.tap.enabled=true to turn it on)."));
            return;
          }
          handler.stream(exchange);
          return;
        }
        if (path.equals("/api/v1/runtime")) {
          requireMethod(exchange, "GET");
          writeJson(exchange, 200, queryService.runtimePayload());
          return;
        }
        if (path.equals("/api/v1/runtime/health")) {
          requireMethod(exchange, "GET");
          writeJson(exchange, 200, queryService.healthPayload());
          return;
        }
        if (path.equals("/api/v1/runtime/status")) {
          requireMethod(exchange, "GET");
          writeJson(exchange, 200, queryService.runtimeStatusPayload());
          return;
        }
        if (path.equals("/api/v1/metrics")) {
          requireMethod(exchange, "GET");
          writeJson(exchange, 200, queryService.metricsPayload());
          return;
        }
        if (path.equals("/api/v1/runtime/schemas")) {
          requireMethod(exchange, "GET");
          writeJson(exchange, 200, queryService.runtimeSchemasPayload());
          return;
        }
        if (path.equals("/api/v1/runtime/schema-issues")) {
          requireMethod(exchange, "GET");
          writeJson(exchange, 200, queryService.runtimeSchemaIssuesPayload());
          return;
        }
        if (path.equals("/api/v1/events/recent")) {
          requireMethod(exchange, "GET");
          int limit = parseLimitQueryParam(query, 20);
          writeJson(exchange, 200, queryService.recentEventsPayload(limit));
          return;
        }
        if (path.equals("/api/v1/events/summary")) {
          requireMethod(exchange, "GET");
          writeJson(exchange, 200, queryService.eventSummaryPayload());
          return;
        }
        if (hasSinglePathSegment(path, "/api/v1/events/tables/")) {
          requireMethod(exchange, "GET");
          int limit = parseLimitQueryParam(query, 10);
          String tableDisplayName =
              decodePathSegment(path.substring("/api/v1/events/tables/".length()));
          writeJson(exchange, 200, queryService.tableEventsPayload(tableDisplayName, limit));
          return;
        }
        if (path.equals("/api/v1/requests")) {
          if (exchange.getRequestMethod().equalsIgnoreCase("GET")) {
            Integer limit = query.containsKey("limit") ? parseLimitQueryParam(query, 0) : null;
            writeJson(exchange, 200, queryService.requestsPayload(query.get("state"), limit));
            return;
          }
          if (exchange.getRequestMethod().equalsIgnoreCase("POST")) {
            requireJsonContentType(exchange);
            Map<String, Object> payload = parseJsonObjectBody(exchange);
            ControlPlaneCommandService.RequestPayload requestPayload = toRequestPayload(payload);
            validateEncodedPrimaryKeyBounds(requestPayload);
            DumpRequest request;
            try {
              request = commandService.submit(requestPayload);
            } catch (DateTimeParseException e) {
              throw new IllegalArgumentException(
                  "invalid temporal value in request: " + e.getMessage(), e);
            }
            writeJson(
                exchange,
                201,
                Map.of(
                    "accepted", true,
                    "request", queryService.requestPayload(request.requestId())));
            return;
          }
          throw MethodNotAllowedException.forMethods(exchange.getRequestMethod(), "GET", "POST");
        }
        if (hasSinglePathSegment(path, "/api/v1/requests/")) {
          requireMethod(exchange, "GET");
          String requestId = decodePathSegment(path.substring("/api/v1/requests/".length()));
          writeJson(exchange, 200, queryService.requestPayload(requestId));
          return;
        }

        writeJson(exchange, 404, Map.of("error", "not_found", "message", "No route matches " + path));
      } catch (ForbiddenException e) {
        if (exchange.getResponseCode() == -1) {
          writeError(exchange, 403, "forbidden", e.getMessage(), null);
        }
      } catch (UnsupportedMediaTypeException e) {
        if (exchange.getResponseCode() == -1) {
          writeError(exchange, 415, "unsupported_media_type", e.getMessage(), null);
        }
      } catch (MethodNotAllowedException e) {
        if (exchange.getResponseCode() == -1) {
          writeError(exchange, 405, "method_not_allowed", e.getMessage(), e.allowHeaderValue());
        }
      } catch (DumpRequestNotFoundException e) {
        if (exchange.getResponseCode() == -1) {
          writeError(exchange, 404, "not_found", e.getMessage(), null);
        }
      } catch (ControlPlaneCommandService.RequestSubmissionUnavailableException e) {
        if (exchange.getResponseCode() == -1) {
          writeError(exchange, 503, "service_unavailable", e.getMessage(), null);
        }
      } catch (RequestTooLargeException e) {
        if (exchange.getResponseCode() == -1) {
          writeError(exchange, 413, "request_too_large", e.getMessage(), null);
        }
      } catch (IllegalArgumentException e) {
        if (exchange.getResponseCode() == -1) {
          writeError(exchange, 400, "bad_request", e.getMessage(), null);
        }
      } catch (RuntimeException e) {
        if (exchange.getResponseCode() == -1) {
          writeError(
              exchange,
              500,
              "internal_error",
              e.getMessage() == null ? "Unexpected internal failure" : e.getMessage(),
              null);
        } else {
          log.warn(
              "control-plane handler failed after response headers were sent (status={}): {}",
              exchange.getResponseCode(),
              e.getMessage(),
              e);
        }
      } finally {
        exchange.close();
      }
    }
  }

  private void requireMethod(HttpExchange exchange, String method) {
    if (!exchange.getRequestMethod().equalsIgnoreCase(method)) {
      throw MethodNotAllowedException.forMethods(exchange.getRequestMethod(), method);
    }
  }

  private void enforceBrowserAndHostGuards(HttpExchange exchange) {
    List<String> fetchSiteValues = exchange.getRequestHeaders().get("Sec-Fetch-Site");
    if (fetchSiteValues != null) {
      for (String value : fetchSiteValues) {
        if (value != null && "cross-site".equalsIgnoreCase(value.trim())) {
          throw new ForbiddenException("cross-site browser requests are forbidden");
        }
      }
    }

    HostPort requestHost = parseOptionalHostHeader(exchange);
    if (requestHost != null && !isPermittedHost(requestHost.host())) {
      throw new ForbiddenException(
          allowNonLoopback
              ? "Host header must be a loopback name, an IP literal, or a name listed in"
                  + " dblog.control-plane.allowed-hosts"
              : "Host header must target a loopback address when allow-non-loopback is false");
    }

    List<String> originValues = exchange.getRequestHeaders().get("Origin");
    if (originValues != null && !originValues.isEmpty()) {
      if (originValues.size() != 1 || requestHost == null) {
        throw new ForbiddenException("cross-origin browser requests are forbidden");
      }
      String rawOrigin = originValues.get(0);
      HostPort originHost = parseHttpOrigin(rawOrigin);
      // A TLS-terminating proxy that forwards the browser's Host unchanged turns an https origin
      // on the default port into a Host header without a port, which parses as port 80. An
      // explicit ":80" in the Host header does not qualify.
      boolean httpsDefaultPortThroughProxy =
          originHost != null
              && isHttpsOrigin(rawOrigin)
              && originHost.port() == 443
              && !hasExplicitPort(exchange.getRequestHeaders().getFirst("Host"));
      if (originHost == null
          || !originHost.host().equals(requestHost.host())
          || (originHost.port() != requestHost.port() && !httpsDefaultPortThroughProxy)) {
        throw new ForbiddenException("cross-origin browser requests are forbidden");
      }
    }
  }

  private static HostPort parseOptionalHostHeader(HttpExchange exchange) {
    List<String> hostValues = exchange.getRequestHeaders().get("Host");
    if (hostValues == null || hostValues.isEmpty()) {
      return null;
    }
    if (hostValues.size() != 1) {
      throw new ForbiddenException("multiple Host headers are not permitted");
    }
    String raw = hostValues.get(0);
    if (raw == null || raw.isBlank()) {
      return null;
    }
    HostPort parsed = parseHostPort(raw);
    if (parsed == null) {
      throw new ForbiddenException("invalid Host header");
    }
    return parsed;
  }

  private static HostPort parseHttpOrigin(String rawOrigin) {
    if (rawOrigin == null) {
      return null;
    }
    String trimmed = rawOrigin.trim();
    if (isHttpsOrigin(trimmed)) {
      String authority = trimmed.substring("https://".length());
      HostPort parsed = parseHostPort(authority);
      if (parsed == null || hasExplicitPort(authority)) {
        return parsed;
      }
      return new HostPort(parsed.host(), 443);
    }
    if (trimmed.length() <= "http://".length()
        || !trimmed.regionMatches(true, 0, "http://", 0, "http://".length())) {
      return null;
    }
    return parseHostPort(trimmed.substring("http://".length()));
  }

  private static boolean isHttpsOrigin(String rawOrigin) {
    String trimmed = rawOrigin.trim();
    return trimmed.length() > "https://".length()
        && trimmed.regionMatches(true, 0, "https://", 0, "https://".length());
  }

  private static boolean hasExplicitPort(String authority) {
    int closeBracket = authority.lastIndexOf(']');
    return authority.indexOf(':', closeBracket + 1) >= 0;
  }

  private boolean isPermittedHost(String normalizedHost) {
    if (isLoopbackHost(normalizedHost)) {
      return true;
    }
    if (!allowNonLoopback) {
      return false;
    }
    // DNS rebinding can only forge a DNS name, never an IP literal.
    return isIpLiteral(normalizedHost) || allowedHosts.contains(normalizedHost);
  }

  private static boolean isIpLiteral(String normalizedHost) {
    if (normalizedHost.startsWith("[") && normalizedHost.endsWith("]")) {
      String inner = normalizedHost.substring(1, normalizedHost.length() - 1);
      if (inner.indexOf(':') < 0) {
        return false;
      }
      for (int index = 0; index < inner.length(); index++) {
        char ch = inner.charAt(index);
        if (!(ch == ':' || ch == '.' || (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f'))) {
          return false;
        }
      }
      return true;
    }
    String[] octets = normalizedHost.split("\\.", -1);
    if (octets.length != 4) {
      return false;
    }
    for (String octet : octets) {
      if (octet.isEmpty()
          || octet.length() > 3
          || !octet.chars().allMatch(ch -> ch >= '0' && ch <= '9')) {
        return false;
      }
      if (Integer.parseInt(octet) > 255) {
        return false;
      }
    }
    return true;
  }

  /**
   * Normalizes {@code dblog.control-plane.allowed-hosts} to lower-case host names without ports.
   * Blank entries are skipped. Also used by configuration validation so that {@code
   * startup-check} rejects the same entries as the server.
   *
   * @throws IllegalArgumentException if an entry is not a valid host name or {@code host:port}
   */
  public static Set<String> normalizeAllowedHosts(List<String> allowedHosts) {
    if (allowedHosts == null || allowedHosts.isEmpty()) {
      return Set.of();
    }
    java.util.HashSet<String> normalized = new java.util.HashSet<>();
    for (String entry : allowedHosts) {
      if (entry == null || entry.isBlank()) {
        continue;
      }
      HostPort parsed = parseHostPort(entry);
      if (parsed == null) {
        throw new IllegalArgumentException(
            "dblog.control-plane.allowed-hosts entry is not a valid host name: " + entry);
      }
      normalized.add(parsed.host());
    }
    return Set.copyOf(normalized);
  }

  private static HostPort parseHostPort(String rawAuthority) {
    if (rawAuthority == null) {
      return null;
    }
    String trimmed = rawAuthority.trim();
    if (trimmed.isEmpty()) {
      return null;
    }
    for (int index = 0; index < trimmed.length(); index++) {
      char ch = trimmed.charAt(index);
      if (ch <= 0x20 || ch == '@' || ch == '/' || ch == '?' || ch == '#') {
        return null;
      }
    }
    if (trimmed.startsWith("[")) {
      int closeBracket = trimmed.indexOf(']');
      if (closeBracket <= 1) {
        return null;
      }
      String hostPart = trimmed.substring(0, closeBracket + 1).toLowerCase(Locale.ROOT);
      String remainder = trimmed.substring(closeBracket + 1);
      if (remainder.isEmpty()) {
        return new HostPort(hostPart, 80);
      }
      if (!remainder.startsWith(":")) {
        return null;
      }
      int parsedPort = parseTcpPort(remainder.substring(1));
      return parsedPort < 0 ? null : new HostPort(hostPart, parsedPort);
    }
    int colon = trimmed.indexOf(':');
    if (colon < 0) {
      return new HostPort(trimmed.toLowerCase(Locale.ROOT), 80);
    }
    if (trimmed.indexOf(':', colon + 1) >= 0) {
      return null;
    }
    String hostPart = trimmed.substring(0, colon).toLowerCase(Locale.ROOT);
    if (hostPart.isEmpty()) {
      return null;
    }
    int parsedPort = parseTcpPort(trimmed.substring(colon + 1));
    return parsedPort < 0 ? null : new HostPort(hostPart, parsedPort);
  }

  private static int parseTcpPort(String rawPort) {
    if (rawPort.isEmpty() || rawPort.length() > 5) {
      return -1;
    }
    int value = 0;
    for (int index = 0; index < rawPort.length(); index++) {
      char ch = rawPort.charAt(index);
      if (ch < '0' || ch > '9') {
        return -1;
      }
      value = value * 10 + (ch - '0');
    }
    return value >= 1 && value <= 65535 ? value : -1;
  }

  private static boolean isLoopbackHost(String normalizedHost) {
    return "localhost".equals(normalizedHost)
        || "127.0.0.1".equals(normalizedHost)
        || "[::1]".equals(normalizedHost);
  }

  private static void requireJsonContentType(HttpExchange exchange) {
    List<String> values = exchange.getRequestHeaders().get("Content-Type");
    if (values == null || values.size() != 1) {
      throw new UnsupportedMediaTypeException("Content-Type must be application/json");
    }
    String raw = values.get(0);
    if (raw == null || raw.isBlank()) {
      throw new UnsupportedMediaTypeException("Content-Type must be application/json");
    }
    int semicolon = raw.indexOf(';');
    String mediaType = (semicolon >= 0 ? raw.substring(0, semicolon) : raw).trim();
    if (!"application/json".equalsIgnoreCase(mediaType)) {
      throw new UnsupportedMediaTypeException("Content-Type must be application/json");
    }
  }

  /**
   * Normalises a raw request path for route matching by stripping a single trailing slash when
   * the path is not the bare root, so {@code /api/v1/runtime/} matches {@code /api/v1/runtime}.
   */
  private static String normalizeRoutePath(String path) {
    if (path == null || path.length() <= 1) {
      return path;
    }
    if (path.endsWith("/")) {
      return path.substring(0, path.length() - 1);
    }
    return path;
  }

  private static boolean hasSinglePathSegment(String rawPath, String prefix) {
    if (!rawPath.startsWith(prefix)) {
      return false;
    }
    String rawSegment = rawPath.substring(prefix.length());
    return !rawSegment.isEmpty() && rawSegment.indexOf('/') < 0;
  }

  /**
   * Decodes a single raw URI path segment once per RFC 3986 percent-encoding rules. Unlike
   * {@link java.net.URLDecoder}, literal {@code +} characters remain {@code +} and encoded
   * sequences such as {@code %25} are decoded exactly once.
   */
  static String decodePathSegment(String rawSegment) {
    if (rawSegment.indexOf('%') < 0) {
      return rawSegment;
    }
    ByteArrayOutputStream bytes = new ByteArrayOutputStream(rawSegment.length());
    int length = rawSegment.length();
    for (int index = 0; index < length; index++) {
      char ch = rawSegment.charAt(index);
      if (ch == '%') {
        if (index + 2 >= length) {
          throw new IllegalArgumentException(
              "malformed percent-encoding in URL path segment: " + rawSegment);
        }
        int hi = asciiHexDigit(rawSegment.charAt(index + 1));
        int lo = asciiHexDigit(rawSegment.charAt(index + 2));
        if (hi < 0 || lo < 0) {
          throw new IllegalArgumentException(
              "malformed percent-encoding in URL path segment: " + rawSegment);
        }
        bytes.write((hi << 4) | lo);
        index += 2;
      } else if (ch < 0x80) {
        bytes.write(ch);
      } else {
        int codePoint = rawSegment.codePointAt(index);
        if (Character.isSupplementaryCodePoint(codePoint)) {
          index++;
        }
        byte[] utf8 = new String(Character.toChars(codePoint)).getBytes(StandardCharsets.UTF_8);
        bytes.write(utf8, 0, utf8.length);
      }
    }
    try {
      return StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(bytes.toByteArray()))
          .toString();
    } catch (CharacterCodingException e) {
      throw new IllegalArgumentException(
          "invalid UTF-8 percent-encoding in URL path segment: " + rawSegment, e);
    }
  }

  private static int asciiHexDigit(char ch) {
    if (ch >= '0' && ch <= '9') {
      return ch - '0';
    }
    if (ch >= 'a' && ch <= 'f') {
      return 10 + (ch - 'a');
    }
    if (ch >= 'A' && ch <= 'F') {
      return 10 + (ch - 'A');
    }
    return -1;
  }

  /**
   * Parses the {@code limit} query parameter as a non-negative integer, returning
   * {@code defaultLimit} when the caller omitted it. Negative values and non-numeric
   * text fail with {@link IllegalArgumentException}, which the outer handler maps to
   * {@code 400 bad_request}. Previously a {@code limit=-1} silently accepted as "no
   * limit" and returned an empty result — confusing for a client expecting either a
   * validation error or a capped response.
   */
  private static int parseLimitQueryParam(Map<String, String> query, int defaultLimit) {
    String raw = query.get("limit");
    if (raw == null) {
      return defaultLimit;
    }
    int value;
    try {
      value = Integer.parseInt(raw);
    } catch (NumberFormatException ex) {
      throw new IllegalArgumentException("limit must be a non-negative integer, got: " + raw);
    }
    if (value < 0) {
      throw new IllegalArgumentException("limit must be non-negative, got: " + value);
    }
    return value;
  }

  private void writeJson(HttpExchange exchange, int statusCode, Object payload) throws IOException {
    byte[] body = JsonCodec.encode(payload).getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
    exchange.sendResponseHeaders(statusCode, body.length);
    exchange.getResponseBody().write(body);
  }

  private void writeError(
      HttpExchange exchange,
      int statusCode,
      String errorCode,
      String message,
      String allowHeaderValue)
      throws IOException {
    if (exchange.getResponseCode() != -1) {
      log.debug(
          "suppressing {} ({}) error response because response headers were already sent",
          statusCode,
          errorCode);
      return;
    }
    if (allowHeaderValue != null) {
      exchange.getResponseHeaders().set("Allow", allowHeaderValue);
    }
    writeJson(
        exchange,
        statusCode,
        Map.of(
            "error", errorCode,
            "message", message == null ? "" : message));
  }

  private String readBody(HttpExchange exchange) throws IOException {
    try (InputStream inputStream = exchange.getRequestBody()) {
      long declaredLength = parseContentLength(exchange);
      if (declaredLength > maxRequestBodyBytes) {
        throw new RequestTooLargeException(
            "request body exceeds the configured control-plane limit of "
                + maxRequestBodyBytes
                + " bytes");
      }
      ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      byte[] chunk = new byte[8192];
      long total = 0L;
      int read;
      while ((read = inputStream.read(chunk)) > 0) {
        total += read;
        if (total > maxRequestBodyBytes) {
          throw new RequestTooLargeException(
              "request body exceeds the configured control-plane limit of "
                  + maxRequestBodyBytes
                  + " bytes");
        }
        buffer.write(chunk, 0, read);
      }
      return buffer.toString(StandardCharsets.UTF_8);
    }
  }

  private long parseContentLength(HttpExchange exchange) {
    String raw = exchange.getRequestHeaders().getFirst("Content-Length");
    if (raw == null || raw.isBlank()) {
      return -1L;
    }
    try {
      return Long.parseLong(raw.trim());
    } catch (NumberFormatException ignored) {
      return -1L;
    }
  }

  private Map<String, Object> parseJsonObjectBody(HttpExchange exchange) throws IOException {
    Object parsed;
    try {
      parsed = JsonCodec.parse(readBody(exchange));
    } catch (RequestTooLargeException failure) {
      throw failure;
    } catch (RuntimeException failure) {
      throw new IllegalArgumentException("malformed JSON", failure);
    }
    if (!(parsed instanceof Map<?, ?> rawMap)) {
      throw new IllegalArgumentException("request body must be a JSON object");
    }
    LinkedHashMap<String, Object> payload = new LinkedHashMap<>();
    for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
      payload.put(String.valueOf(entry.getKey()), entry.getValue());
    }
    return payload;
  }

  private ControlPlaneCommandService.RequestPayload toRequestPayload(Map<String, Object> payload) {
    Objects.requireNonNull(payload, "payload");
    String scope = requireOptionalString(payload.get("scope"), "scope");
    Object rawTable = payload.get("table");
    if (rawTable != null && !(rawTable instanceof Map<?, ?>)) {
      throw new IllegalArgumentException("table must be a JSON object when provided");
    }
    Object rawPrimaryKeyLiterals = payload.get("primaryKeyLiterals");
    if (rawPrimaryKeyLiterals != null && !(rawPrimaryKeyLiterals instanceof List<?>)) {
      throw new IllegalArgumentException("primaryKeyLiterals must be a JSON array when provided");
    }
    @SuppressWarnings("unchecked")
    Map<String, Object> table = (Map<String, Object>) rawTable;
    List<String> primaryKeyLiterals = extractPrimaryKeyLiterals(rawPrimaryKeyLiterals);
    return new ControlPlaneCommandService.RequestPayload(
        scope,
        table == null
            ? null
            : new ControlPlaneCommandService.TablePayload(
                requireOptionalBoundedString(
                    table.get("databaseName"), "table.databaseName", MAX_TABLE_IDENTIFIER_LENGTH),
                requireOptionalBoundedString(
                    table.get("schemaName"), "table.schemaName", MAX_TABLE_IDENTIFIER_LENGTH),
                requireOptionalBoundedString(
                    table.get("tableName"), "table.tableName", MAX_TABLE_IDENTIFIER_LENGTH)),
        primaryKeyLiterals);
  }

  private void validateEncodedPrimaryKeyBounds(
      ControlPlaneCommandService.RequestPayload requestPayload) {
    if (!queryService.isRequestSubmissionAvailable()) {
      return;
    }
    if (requestPayload.scope() == null
        || !"PRIMARY_KEYS".equalsIgnoreCase(requestPayload.scope().trim())) {
      return;
    }
    ControlPlaneCommandService.TablePayload table = requestPayload.table();
    List<String> literals = requestPayload.primaryKeyLiterals();
    if (table == null
        || literals == null
        || literals.isEmpty()
        || literals.size() > DumpRequest.MAX_PRIMARY_KEY_LITERALS) {
      return;
    }
    if (table.databaseName() == null
        || table.databaseName().isBlank()
        || table.schemaName() == null
        || table.schemaName().isBlank()
        || table.tableName() == null
        || table.tableName().isBlank()) {
      return;
    }
    if (commandService.stateStore().schemas() == null) {
      return;
    }
    TableId tableId =
        new TableId(
            table.databaseName().trim(), table.schemaName().trim(), table.tableName().trim());
    Optional<TableSchema> schema =
        commandService
            .stateStore()
            .schemas()
            .loadContractSchema(tableId.displayName())
            .or(() -> commandService.stateStore().schemas().loadObservedSchema(tableId.displayName()));
    if (schema.isEmpty()) {
      return;
    }
    TableSchema resolvedSchema = schema.orElseThrow();
    for (int index = 0; index < literals.size(); index++) {
      PrimaryKeyTuple tuple;
      try {
        tuple = resolvedSchema.primaryKeyTupleFromLiteral(literals.get(index));
      } catch (IllegalArgumentException ignored) {
        // Defer schema canonicalization errors to commandService.submit() so validation order
        // stays centralized in the command service.
        continue;
      }
      for (PrimaryKeyValue value : tuple.values()) {
        if (value.literal().length() > MAX_PRIMARY_KEY_LITERAL_LENGTH) {
          throw new IllegalArgumentException(
              "primaryKeyLiterals["
                  + index
                  + "] expands past maximum storage length of "
                  + MAX_PRIMARY_KEY_LITERAL_LENGTH
                  + " characters");
        }
      }
      if (PrimaryKeyTupleCodec.encode(tuple).length() > MAX_PRIMARY_KEY_LITERAL_LENGTH) {
        throw new IllegalArgumentException(
            "primaryKeyLiterals["
                + index
                + "] exceeds maximum encoded storage length of "
                + MAX_PRIMARY_KEY_LITERAL_LENGTH
                + " characters");
      }
    }
  }

  private static List<String> extractPrimaryKeyLiterals(Object rawPrimaryKeyLiterals) {
    if (!(rawPrimaryKeyLiterals instanceof List<?> values)) {
      return List.of();
    }
    List<String> literals = new ArrayList<>(values.size());
    for (int index = 0; index < values.size(); index++) {
      Object entry = values.get(index);
      if (entry == null) {
        throw new IllegalArgumentException(
            "primaryKeyLiterals[" + index + "] must not be null");
      }
      if (!(entry instanceof String literal)) {
        throw new IllegalArgumentException(
            "primaryKeyLiterals[" + index + "] must be a JSON string");
      }
      if (literal.length() > MAX_PRIMARY_KEY_LITERAL_LENGTH) {
        throw new IllegalArgumentException(
            "primaryKeyLiterals["
                + index
                + "] must not exceed "
                + MAX_PRIMARY_KEY_LITERAL_LENGTH
                + " characters");
      }
      literals.add(literal);
    }
    return List.copyOf(literals);
  }

  private static String requireOptionalString(Object value, String fieldName) {
    if (value == null) {
      return null;
    }
    if (!(value instanceof String string)) {
      throw new IllegalArgumentException(fieldName + " must be a JSON string");
    }
    return string;
  }

  private static String requireOptionalBoundedString(
      Object value, String fieldName, int maxLength) {
    String string = requireOptionalString(value, fieldName);
    if (string != null && string.length() > maxLength) {
      throw new IllegalArgumentException(
          fieldName + " must not exceed " + maxLength + " characters");
    }
    return string;
  }

  private static Map<String, String> parseQuery(URI uri) {
    LinkedHashMap<String, String> query = new LinkedHashMap<>();
    String rawQuery = uri.getRawQuery();
    if (rawQuery == null || rawQuery.isBlank()) {
      return query;
    }
    for (String pair : rawQuery.split("&")) {
      if (pair.isBlank()) {
        continue;
      }
      int separator = pair.indexOf('=');
      if (separator < 0) {
        query.put(urlDecode(pair), "");
      } else {
        query.put(urlDecode(pair.substring(0, separator)), urlDecode(pair.substring(separator + 1)));
      }
    }
    return query;
  }

  private static String urlDecode(String value) {
    return java.net.URLDecoder.decode(value, StandardCharsets.UTF_8);
  }

  private static final class MethodNotAllowedException extends RuntimeException {
    private final String allowHeaderValue;

    private MethodNotAllowedException(String message, String allowHeaderValue) {
      super(message);
      this.allowHeaderValue = allowHeaderValue;
    }

    private String allowHeaderValue() {
      return allowHeaderValue;
    }

    private static MethodNotAllowedException forMethods(String actualMethod, String... allowedMethods) {
      String allowValue = String.join(", ", allowedMethods);
      String allowedLabel = String.join(" or ", allowedMethods);
      return new MethodNotAllowedException(
          "Expected " + allowedLabel + " but received " + actualMethod, allowValue);
    }
  }

  private static final class RequestTooLargeException extends RuntimeException {
    private RequestTooLargeException(String message) {
      super(message);
    }
  }

  private static final class ForbiddenException extends RuntimeException {
    private ForbiddenException(String message) {
      super(message);
    }
  }

  private static final class UnsupportedMediaTypeException extends RuntimeException {
    private UnsupportedMediaTypeException(String message) {
      super(message);
    }
  }

  private record HostPort(String host, int port) {}
}
