package io.github.aandreakis.dblog.tap;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.io.OutputStream;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * HTTP handler for {@code GET /api/v1/tap/stream}. Mounted by {@link
 * io.github.aandreakis.dblog.controlplane.http.ControlPlaneHttpServer} when a tap has
 * been attached.
 *
 * <p>The endpoint is chunked NDJSON, exactly one subscriber at a time; a new connection displaces
 * any existing one, matching TCP-like "last-wins" semantics. Displacement and {@link #stopAll()}
 * invalidate the old subscriber's queue token atomically, interrupt the displaced writer thread,
 * and close the displaced exchange and response stream so stalled clients neither pin worker
 * threads nor steal lines from the active subscriber.
 *
 * <h2>Delivery semantics: at-most-once per subscriber</h2>
 *
 * There is a narrow window between {@code queue.poll(...)} and a successful
 * {@code out.write(...) + out.flush(...)} in which a line exists only as a local {@code byte[]}
 * variable. If the client disconnects in that window (EPIPE on {@code write}, socket closed
 * during flush, TCP reset), the handler catches the {@code IOException}, logs at debug, and the
 * line is dropped: already popped from the queue, not delivered to anyone.
 */
public final class TapHttpHandler {
  private static final Logger log = LoggerFactory.getLogger(TapHttpHandler.class);
  private static final long POLL_TIMEOUT_MS = 200L;
  private static final long FALLBACK_CLOSE_GRACE_MS = 50L;
  private static final String TAP_NOT_ENABLED_MESSAGE =
      "Set dblog.tap.enabled=true to turn the tap on.";
  // Plain Jackson mapper for control-plane JSON error bodies. Separate from the tap event mapper
  // in TapObjectMapper so we don't carry the tap mixins / custom Instant serialiser into
  // unrelated HTTP error payloads.
  private static final ObjectMapper ERROR_JSON_MAPPER = new ObjectMapper();

  private final Tap tap;
  private final Object subscriberLock = new Object();
  private Subscriber active;

  public TapHttpHandler(Tap tap) {
    this.tap = Objects.requireNonNull(tap, "tap");
  }

  public void stream(HttpExchange exchange) throws IOException {
    if (!requireGet(exchange)) {
      return;
    }
    ActiveTap activeTap = resolveActiveTap(exchange);
    if (activeTap == null) {
      return;
    }

    TapQueue queue = activeTap.queue();
    Subscriber current;
    Subscriber previous;
    synchronized (subscriberLock) {
      long token = queue.activateSubscriber();
      current = new Subscriber(token, exchange, Thread.currentThread());
      previous = active;
      active = current;
    }
    if (previous != null) {
      previous.stop(true);
    }

    try {
      if (current.stopRequested()) {
        return;
      }
      exchange.getResponseHeaders().set("Content-Type", "application/x-ndjson; charset=utf-8");
      exchange.getResponseHeaders().set("Cache-Control", "no-store");
      // sendResponseHeaders(200, 0) triggers chunked transfer encoding with no Content-Length.
      exchange.sendResponseHeaders(200, 0);

      OutputStream out = exchange.getResponseBody();
      current.attachResponseBody(out);

      long standbyEnteredNanos = -1L;
      while (!current.stopRequested()) {
        byte[] line;
        try {
          line = queue.poll(current.token(), POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
          if (!current.stopRequested()) {
            Thread.currentThread().interrupt();
          }
          break;
        }
        if (current.stopRequested()) {
          break;
        }
        if (line != null) {
          out.write(line);
          out.flush();
        }
        if (current.stopRequested()) {
          break;
        }

        long fullSince = queue.queueFullSinceNanos();
        long now = System.nanoTime();
        if (fullSince != -1L
            && standbyEnteredNanos == -1L
            && (now - fullSince) >= activeTap.standbyThresholdNanos()) {
          standbyEnteredNanos = now;
          long fullMillis = Math.max(0L, (now - fullSince) / 1_000_000L);
          byte[] standby = activeTap.buildStandbyPayload(fullMillis);
          out.write(standby);
          out.flush();
        } else if (fullSince == -1L && standbyEnteredNanos != -1L) {
          long standbyMillis = Math.max(0L, (now - standbyEnteredNanos) / 1_000_000L);
          byte[] resumed = activeTap.buildResumedPayload(standbyMillis);
          standbyEnteredNanos = -1L;
          out.write(resumed);
          out.flush();
        }
      }
      if (current.isDisplaced() && !current.isClosed()) {
        writeDisplacedBestEffort(out, activeTap);
      }
    } catch (IOException ioe) {
      // Client disconnected or subscriber was displaced/stopped mid-stream.
      log.debug("tap subscriber disconnected: {}", ioe.getMessage());
    } finally {
      synchronized (subscriberLock) {
        if (active == current) {
          active = null;
          queue.deactivateSubscriber(current.token());
        }
      }
      if (current.stopRequested()) {
        // Restore interrupt BEFORE closing response stream/exchange so JDK's
        // ChunkedOutputStream.close() -> SocketChannel.write("0\r\n\r\n") aborts immediately
        // with ClosedByInterruptException instead of blocking on a full TCP send buffer.
        Thread.currentThread().interrupt();
      }
      try {
        current.closeStreamAndExchange();
      } finally {
        current.markExited();
        if (current.stopRequested()) {
          // Clear displacement/stopAll interrupt so pooled worker threads return clean.
          Thread.interrupted();
        }
      }
    }
  }

  /** Displace any in-flight subscriber, e.g. on control-plane shutdown. */
  public void stopAll() {
    Subscriber previous;
    synchronized (subscriberLock) {
      previous = active;
      active = null;
      if (tap instanceof ActiveTap activeTap) {
        activeTap.queue().stop();
      }
    }
    if (previous != null) {
      previous.stop(false);
    }
  }

  private static void writeDisplacedBestEffort(OutputStream out, ActiveTap activeTap) {
    // Clear the displacement interrupt briefly so a healthy NIO SocketChannel can deliver the
    // terminal tap.displaced line without failing with ClosedByInterruptException. If the client's
    // send buffer is stalled, dblog-tap-close-fallback interrupts and closes the stream after
    // FALLBACK_CLOSE_GRACE_MS.
    Thread.interrupted();
    try {
      out.write(activeTap.buildDisplacedPayload());
      out.flush();
    } catch (IOException | RuntimeException ignored) {
      // Best-effort notification only. Stream teardown follows immediately in finally.
    }
  }

  /**
   * Writes a 405 with {@code Allow: GET} and returns {@code false} if the request is not a GET;
   * otherwise returns {@code true}.
   */
  private static boolean requireGet(HttpExchange exchange) throws IOException {
    if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
      return true;
    }
    exchange.getResponseHeaders().set("Allow", "GET");
    writeJsonError(exchange, 405, "method_not_allowed", null);
    return false;
  }

  /**
   * Returns the underlying {@link ActiveTap} when the tap is enabled; otherwise writes a 503
   * and returns {@code null}.
   */
  private ActiveTap resolveActiveTap(HttpExchange exchange) throws IOException {
    if (tap instanceof ActiveTap activeTap) {
      return activeTap;
    }
    writeJsonError(exchange, 503, "tap_not_enabled", TAP_NOT_ENABLED_MESSAGE);
    return null;
  }

  private static void writeJsonError(
      HttpExchange exchange, int statusCode, String errorCode, String message) throws IOException {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("error", errorCode);
    if (message != null) {
      payload.put("message", message);
    }
    byte[] body;
    try {
      body = ERROR_JSON_MAPPER.writeValueAsBytes(payload);
    } catch (JsonProcessingException e) {
      throw new IOException("Failed to serialize tap error payload", e);
    }
    exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
    exchange.sendResponseHeaders(statusCode, body.length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(body);
    }
  }

  private static final class Subscriber {
    private final long token;
    private final HttpExchange exchange;
    private final Thread writerThread;
    private final AtomicBoolean stopRequested = new AtomicBoolean(false);
    private final AtomicBoolean displaced = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean bodyClosed = new AtomicBoolean(false);
    private final AtomicBoolean exchangeClosed = new AtomicBoolean(false);
    private final CountDownLatch exited = new CountDownLatch(1);
    private boolean exitedFlag;
    private volatile OutputStream responseBody;

    Subscriber(long token, HttpExchange exchange, Thread writerThread) {
      this.token = token;
      this.exchange = exchange;
      this.writerThread = writerThread;
    }

    long token() {
      return token;
    }

    boolean stopRequested() {
      return stopRequested.get();
    }

    boolean isDisplaced() {
      return displaced.get();
    }

    boolean isClosed() {
      return closed.get();
    }

    void attachResponseBody(OutputStream responseBody) {
      this.responseBody = responseBody;
      if (closed.get() && bodyClosed.compareAndSet(false, true)) {
        closeQuietly(responseBody);
      }
    }

    synchronized void markExited() {
      exitedFlag = true;
      exited.countDown();
    }

    private synchronized boolean interruptWriterIfActive() {
      if (exitedFlag) {
        return false;
      }
      if (writerThread != Thread.currentThread()) {
        writerThread.interrupt();
      }
      return true;
    }

    void stop(boolean displacedByNewerSubscriber) {
      if (displacedByNewerSubscriber) {
        displaced.set(true);
      }
      if (!stopRequested.compareAndSet(false, true)) {
        return;
      }
      // Interrupt the writer thread first without touching ChunkedOutputStream/HttpExchange
      // synchronously on the displacing subscriber's or stopAll()'s thread. In JDK HttpServer,
      // ChunkedOutputStream is unsynchronized and close() attempts a blocking SocketChannel write.
      if (!interruptWriterIfActive()) {
        return;
      }
      scheduleFallbackClose();
    }

    private void scheduleFallbackClose() {
      if (exited.getCount() == 0L) {
        return;
      }
      Thread.ofVirtual()
          .name("dblog-tap-close-fallback")
          .start(
              () -> {
                try {
                  if (exited.await(FALLBACK_CLOSE_GRACE_MS, TimeUnit.MILLISECONDS)) {
                    return;
                  }
                } catch (InterruptedException ignored) {
                  Thread.currentThread().interrupt();
                }
                if (interruptWriterIfActive()) {
                  closeStreamAndExchange();
                }
              });
    }

    void closeStreamAndExchange() {
      closed.set(true);
      OutputStream out = this.responseBody;
      if (out != null && bodyClosed.compareAndSet(false, true)) {
        closeQuietly(out);
      }
      if (exchangeClosed.compareAndSet(false, true)) {
        closeQuietly(exchange);
      }
    }

    private static void closeQuietly(OutputStream out) {
      if (out == null) {
        return;
      }
      try {
        out.close();
      } catch (IOException | RuntimeException ignored) {
      }
    }

    private static void closeQuietly(HttpExchange exchange) {
      if (exchange == null) {
        return;
      }
      try {
        exchange.close();
      } catch (RuntimeException ignored) {
      }
    }
  }
}
