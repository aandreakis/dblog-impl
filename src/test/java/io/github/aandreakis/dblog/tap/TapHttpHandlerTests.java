package io.github.aandreakis.dblog.tap;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class TapHttpHandlerTests {

  @Test
  void displacementActivelyClosesAndInterruptsStalledSubscriber() throws Exception {
    ActiveTap tap = activeTap(16, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);
    publishWatermark(tap, "lw-1");

    CountDownLatch sub1InWrite = new CountDownLatch(1);
    CountDownLatch neverManuallyReleased = new CountDownLatch(1);
    AtomicBoolean streamClosed = new AtomicBoolean(false);
    OutputStream blockingOut =
        new OutputStream() {
          @Override
          public void write(int b) throws IOException {
            sub1InWrite.countDown();
            try {
              neverManuallyReleased.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              throw new IOException("interrupted", e);
            }
          }

          @Override
          public void write(byte[] b, int off, int len) throws IOException {
            write(b[off]);
          }

          @Override
          public void close() {
            streamClosed.set(true);
          }
        };

    SyntheticTapExchange ex1 = new SyntheticTapExchange("GET", "/api/v1/tap/stream", blockingOut);
    SyntheticTapExchange ex2 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", new ByteArrayOutputStream());

    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      Future<?> sub1 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex1);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub1InWrite.await(2, TimeUnit.SECONDS)).isTrue();

      Future<?> sub2 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex2);
                } catch (IOException ignored) {
                }
              });

      // Subscriber 1 must unwind promptly upon displacement without releasing the latch.
      sub1.get(1, TimeUnit.SECONDS);
      assertThat(ex1.closed.get() || streamClosed.get()).isTrue();

      handler.stopAll();
      sub2.get(1, TimeUnit.SECONDS);
    } finally {
      neverManuallyReleased.countDown();
      handler.stopAll();
      exec.shutdownNow();
    }
  }

  @Test
  void stopAllActivelyClosesAndInterruptsStalledSubscriber() throws Exception {
    ActiveTap tap = activeTap(16, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);
    publishWatermark(tap, "lw-stop");

    CountDownLatch sub1InWrite = new CountDownLatch(1);
    CountDownLatch neverManuallyReleased = new CountDownLatch(1);
    OutputStream blockingOut =
        new OutputStream() {
          @Override
          public void write(int b) throws IOException {
            sub1InWrite.countDown();
            try {
              neverManuallyReleased.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              throw new IOException("interrupted", e);
            }
          }

          @Override
          public void write(byte[] b, int off, int len) throws IOException {
            write(b[off]);
          }
        };

    SyntheticTapExchange ex1 = new SyntheticTapExchange("GET", "/api/v1/tap/stream", blockingOut);
    ExecutorService exec = Executors.newSingleThreadExecutor();
    try {
      Future<?> sub1 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex1);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub1InWrite.await(2, TimeUnit.SECONDS)).isTrue();

      handler.stopAll();
      sub1.get(1, TimeUnit.SECONDS);
      assertThat(ex1.closed.get()).isTrue();
    } finally {
      neverManuallyReleased.countDown();
      exec.shutdownNow();
    }
  }

  @Test
  void displacementUnblocksNonInterruptibleStreamByClosingExchange() throws Exception {
    ActiveTap tap = activeTap(16, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);
    publishWatermark(tap, "lw-nonint");

    CountDownLatch sub1InWrite = new CountDownLatch(1);
    CountDownLatch closedLatch = new CountDownLatch(1);
    OutputStream nonInterruptibleOut =
        new OutputStream() {
          @Override
          public void write(int b) throws IOException {
            sub1InWrite.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline) {
              try {
                if (closedLatch.await(50, TimeUnit.MILLISECONDS)) {
                  throw new IOException("closed");
                }
              } catch (InterruptedException ignored) {
                // Intentionally ignore interrupts to verify active close() unblocks the stream.
              }
            }
          }

          @Override
          public void write(byte[] b, int off, int len) throws IOException {
            write(b[off]);
          }

          @Override
          public void close() {
            closedLatch.countDown();
          }
        };

    SyntheticTapExchange ex1 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", nonInterruptibleOut, closedLatch);
    SyntheticTapExchange ex2 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", new ByteArrayOutputStream());

    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      Future<?> sub1 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex1);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub1InWrite.await(2, TimeUnit.SECONDS)).isTrue();

      Future<?> sub2 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex2);
                } catch (IOException ignored) {
                }
              });

      sub1.get(1, TimeUnit.SECONDS);
      handler.stopAll();
      sub2.get(1, TimeUnit.SECONDS);
    } finally {
      closedLatch.countDown();
      handler.stopAll();
      exec.shutdownNow();
    }
  }

  @Test
  void displacedSubscriberNeverStealsLinesFromNewSubscriber() throws Exception {
    ActiveTap tap = activeTap(32, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);
    publishWatermark(tap, "tok-1");

    CountDownLatch sub1InWrite = new CountDownLatch(1);
    CountDownLatch releaseSub1Write = new CountDownLatch(1);
    List<String> sub1Lines = new CopyOnWriteArrayList<>();
    OutputStream sub1Out =
        new OutputStream() {
          @Override
          public void write(int b) {}

          @Override
          public void write(byte[] b, int off, int len) {
            sub1Lines.add(new String(b, off, len, StandardCharsets.UTF_8));
            sub1InWrite.countDown();
            // Hold inside write() ignoring interrupts/close, then return normally so if
            // subscriber 1 were allowed to poll the queue again it would race subscriber 2.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline) {
              try {
                if (releaseSub1Write.await(50, TimeUnit.MILLISECONDS)) {
                  return;
                }
              } catch (InterruptedException ignored) {
              }
            }
          }
        };

    List<String> sub2Lines = new CopyOnWriteArrayList<>();
    CountDownLatch sub2HeadersSent = new CountDownLatch(1);
    CountDownLatch sub2ReceivedAll = new CountDownLatch(4);
    OutputStream sub2Out =
        new OutputStream() {
          @Override
          public void write(int b) {}

          @Override
          public void write(byte[] b, int off, int len) {
            String line = new String(b, off, len, StandardCharsets.UTF_8);
            sub2Lines.add(line);
            if (line.contains("tok-")) {
              sub2ReceivedAll.countDown();
            }
          }
        };

    SyntheticTapExchange ex1 = new SyntheticTapExchange("GET", "/api/v1/tap/stream", sub1Out);
    SyntheticTapExchange ex2 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", sub2Out, null, sub2HeadersSent);

    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      Future<?> sub1 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex1);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub1InWrite.await(2, TimeUnit.SECONDS)).isTrue();

      Future<?> sub2 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex2);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub2HeadersSent.await(2, TimeUnit.SECONDS)).isTrue();

      // Release sub1 AND enqueue 4 new events for sub2 simultaneously.
      releaseSub1Write.countDown();
      publishWatermark(tap, "tok-2");
      publishWatermark(tap, "tok-3");
      publishWatermark(tap, "tok-4");
      publishWatermark(tap, "tok-5");

      assertThat(sub2ReceivedAll.await(2, TimeUnit.SECONDS)).isTrue();
      sub1.get(1, TimeUnit.SECONDS);

      handler.stopAll();
      sub2.get(1, TimeUnit.SECONDS);

      assertThat(sub1Lines).anyMatch(line -> line.contains("tok-1"));
      assertThat(sub1Lines)
          .noneMatch(
              line ->
                  line.contains("tok-2")
                      || line.contains("tok-3")
                      || line.contains("tok-4")
                      || line.contains("tok-5"));
      assertThat(sub2Lines)
          .anyMatch(line -> line.contains("tok-2"))
          .anyMatch(line -> line.contains("tok-3"))
          .anyMatch(line -> line.contains("tok-4"))
          .anyMatch(line -> line.contains("tok-5"));
    } finally {
      releaseSub1Write.countDown();
      handler.stopAll();
      exec.shutdownNow();
    }
  }

  @Test
  void standbyAndResumedEmitDuringContinuousSlowDrain() throws Exception {
    ActiveTap tap = activeTap(16, 80);
    TapHttpHandler handler = new TapHttpHandler(tap);

    // Pre-fill the queue to capacity so the producer immediately enters saturation.
    for (int i = 0; i < 16; i++) {
      publishWatermark(tap, "seed-" + i);
    }

    List<String> lines = new CopyOnWriteArrayList<>();
    AtomicBoolean slowMode = new AtomicBoolean(true);
    CountDownLatch standbySeen = new CountDownLatch(1);
    CountDownLatch resumedSeen = new CountDownLatch(1);
    AtomicInteger linesWritten = new AtomicInteger();
    OutputStream slowOut =
        new OutputStream() {
          @Override
          public void write(int b) {}

          @Override
          public void write(byte[] b, int off, int len) throws IOException {
            String line = new String(b, off, len, StandardCharsets.UTF_8);
            lines.add(line);
            linesWritten.incrementAndGet();
            if (line.contains("\"kind\":\"stream.standby\"")) {
              standbySeen.countDown();
              slowMode.set(false);
            }
            if (line.contains("\"kind\":\"stream.resumed\"")) {
              resumedSeen.countDown();
            }
            if (slowMode.get()) {
              try {
                // 30ms per line is shorter than standbyThresholdMs (80ms), so resetting
                // queueFullSinceNanos on each line would prevent stream.standby from ever firing.
                Thread.sleep(30);
              } catch (InterruptedException interrupted) {
                throw new IOException("interrupted", interrupted);
              }
            }
          }
        };

    SyntheticTapExchange exchange = new SyntheticTapExchange("GET", "/api/v1/tap/stream", slowOut);
    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      Future<?> producer =
          exec.submit(
              () -> {
                for (int i = 0; i < 12; i++) {
                  publishWatermark(tap, "overflow-" + i);
                }
              });
      // Give producer a moment to block on the full queue before attaching the slow reader.
      Thread.sleep(20);

      Future<?> subscriber =
          exec.submit(
              () -> {
                try {
                  handler.stream(exchange);
                } catch (IOException ignored) {
                }
              });

      assertThat(standbySeen.await(3, TimeUnit.SECONDS))
          .as("expected stream.standby during continuous slow drain; lines=%s", lines)
          .isTrue();
      producer.get(3, TimeUnit.SECONDS);
      assertThat(resumedSeen.await(3, TimeUnit.SECONDS))
          .as("expected stream.resumed once queue drained; lines=%s", lines)
          .isTrue();

      handler.stopAll();
      subscriber.get(2, TimeUnit.SECONDS);

      int standbyIndex = indexOfKind(lines, "stream.standby");
      int resumedIndex = indexOfKind(lines, "stream.resumed");
      assertThat(standbyIndex).isGreaterThanOrEqualTo(0);
      assertThat(resumedIndex).isGreaterThan(standbyIndex);
    } finally {
      slowMode.set(false);
      handler.stopAll();
      exec.shutdownNow();
    }
  }

  @Test
  void displacedSubscriberClearsInterruptFlagBeforeReturningToPool() throws Exception {
    ActiveTap tap = activeTap(16, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);

    CountDownLatch sub1Headers = new CountDownLatch(1);
    SyntheticTapExchange ex1 =
        new SyntheticTapExchange(
            "GET", "/api/v1/tap/stream", new ByteArrayOutputStream(), null, sub1Headers);
    SyntheticTapExchange ex2 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", new ByteArrayOutputStream());

    ExecutorService sub1Pool = Executors.newSingleThreadExecutor();
    ExecutorService sub2Pool = Executors.newSingleThreadExecutor();
    try {
      Future<?> sub1 =
          sub1Pool.submit(
              () -> {
                try {
                  handler.stream(ex1);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub1Headers.await(2, TimeUnit.SECONDS)).isTrue();

      Future<?> sub2 =
          sub2Pool.submit(
              () -> {
                try {
                  handler.stream(ex2);
                } catch (IOException ignored) {
                }
              });

      sub1.get(1, TimeUnit.SECONDS);
      boolean pooledThreadInterrupted =
          sub1Pool.submit(() -> Thread.currentThread().isInterrupted()).get(1, TimeUnit.SECONDS);
      assertThat(pooledThreadInterrupted).isFalse();

      handler.stopAll();
      sub2.get(1, TimeUnit.SECONDS);
    } finally {
      handler.stopAll();
      sub1Pool.shutdownNow();
      sub2Pool.shutdownNow();
    }
  }

  @Test
  void displacementAndStopAllDoNotBlockWhenDisplacedStreamCloseBlocks() throws Exception {
    ActiveTap tap = activeTap(16, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);

    CountDownLatch sub1Headers = new CountDownLatch(1);
    CountDownLatch releaseClose = new CountDownLatch(1);
    AtomicBoolean closeSawInterruptOnWriterThread = new AtomicBoolean(false);
    OutputStream blockingCloseOut =
        new OutputStream() {
          @Override
          public void write(int b) {}

          @Override
          public void close() {
            // Simulate JDK ChunkedOutputStream.close() trying to flush "0\r\n\r\n" to a full
            // SocketChannel: if the calling thread is already interrupted, NIO aborts immediately;
            // if an uninterrupted displacing thread calls close(), it blocks indefinitely.
            if (Thread.currentThread().isInterrupted()) {
              closeSawInterruptOnWriterThread.set(true);
              return;
            }
            try {
              releaseClose.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
              closeSawInterruptOnWriterThread.set(true);
            }
          }
        };

    SyntheticTapExchange ex1 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", blockingCloseOut, null, sub1Headers);
    CountDownLatch sub2Headers = new CountDownLatch(1);
    AtomicBoolean sub2CloseSawInterruptOnWriterThread = new AtomicBoolean(false);
    OutputStream blockingCloseOut2 =
        new OutputStream() {
          @Override
          public void write(int b) {}

          @Override
          public void close() {
            if (Thread.currentThread().isInterrupted()) {
              sub2CloseSawInterruptOnWriterThread.set(true);
              return;
            }
            try {
              releaseClose.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
              sub2CloseSawInterruptOnWriterThread.set(true);
            }
          }
        };
    SyntheticTapExchange ex2 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", blockingCloseOut2, null, sub2Headers);

    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      Future<?> sub1 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex1);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub1Headers.await(2, TimeUnit.SECONDS)).isTrue();
      // Give sub1 a moment to park inside queue.poll().
      Thread.sleep(30);

      Future<?> sub2 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex2);
                } catch (IOException ignored) {
                }
              });

      // Sub2 must send headers promptly without blocking inside sub1's OutputStream.close().
      assertThat(sub2Headers.await(1, TimeUnit.SECONDS))
          .as("displacing subscriber must not block on displaced subscriber's close()")
          .isTrue();
      // Sub1's own writer thread must also exit promptly because it restores interrupt before close.
      sub1.get(1, TimeUnit.SECONDS);
      assertThat(closeSawInterruptOnWriterThread.get()).isTrue();

      // Verify stopAll() also returns immediately without blocking when the active subscriber's
      // close() would block on an uninterrupted caller thread.
      Thread.sleep(30);
      Future<?> stopAllCall = exec.submit(handler::stopAll);
      stopAllCall.get(1, TimeUnit.SECONDS);
      sub2.get(1, TimeUnit.SECONDS);
      assertThat(sub2CloseSawInterruptOnWriterThread.get()).isTrue();
    } finally {
      releaseClose.countDown();
      handler.stopAll();
      exec.shutdownNow();
    }
  }

  @Test
  void displacementBeforeAttachResponseBodyStillClosesResponseStream() throws Exception {
    ActiveTap tap = activeTap(16, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);

    CountDownLatch sub1InHeaders = new CountDownLatch(1);
    CountDownLatch releaseHeaders = new CountDownLatch(1);
    AtomicInteger bodyCloseCalls = new AtomicInteger();
    OutputStream trackedOut =
        new OutputStream() {
          @Override
          public void write(int b) {}

          @Override
          public void close() {
            bodyCloseCalls.incrementAndGet();
          }
        };
    CountDownLatch ex1Closed = new CountDownLatch(1);
    SyntheticTapExchange ex1 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", trackedOut, ex1Closed, null) {
          @Override
          public void sendResponseHeaders(int rCode, long responseLength) {
            sub1InHeaders.countDown();
            try {
              releaseHeaders.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
              // Keep headers in flight until the fallback close has fired.
              try {
                releaseHeaders.await(2, TimeUnit.SECONDS);
              } catch (InterruptedException ignoredAgain) {
              }
            }
            super.sendResponseHeaders(rCode, responseLength);
          }
        };
    SyntheticTapExchange ex2 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", new ByteArrayOutputStream());

    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      Future<?> sub1 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex1);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub1InHeaders.await(2, TimeUnit.SECONDS)).isTrue();

      Future<?> sub2 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex2);
                } catch (IOException ignored) {
                }
              });

      // Wait for fallback close to close ex1 before sendResponseHeaders returns.
      assertThat(ex1Closed.await(2, TimeUnit.SECONDS)).isTrue();
      releaseHeaders.countDown();
      sub1.get(2, TimeUnit.SECONDS);

      assertThat(bodyCloseCalls.get())
          .as("OutputStream obtained after fallback close must still be closed exactly once")
          .isEqualTo(1);

      handler.stopAll();
      sub2.get(2, TimeUnit.SECONDS);
    } finally {
      releaseHeaders.countDown();
      handler.stopAll();
      exec.shutdownNow();
    }
  }

  @Test
  void displacedSubscriberReceivesTerminalTapDisplacedEventWhileStopAllDoesNot() throws Exception {
    ActiveTap tap = activeTap(16, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);

    CountDownLatch sub1Headers = new CountDownLatch(1);
    ByteArrayOutputStream sub1Out = new ByteArrayOutputStream();
    SyntheticTapExchange ex1 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", sub1Out, null, sub1Headers);

    CountDownLatch sub2Headers = new CountDownLatch(1);
    ByteArrayOutputStream sub2Out = new ByteArrayOutputStream();
    SyntheticTapExchange ex2 =
        new SyntheticTapExchange("GET", "/api/v1/tap/stream", sub2Out, null, sub2Headers);

    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      Future<?> sub1 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex1);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub1Headers.await(2, TimeUnit.SECONDS)).isTrue();
      Thread.sleep(25);

      Future<?> sub2 =
          exec.submit(
              () -> {
                try {
                  handler.stream(ex2);
                } catch (IOException ignored) {
                }
              });
      assertThat(sub2Headers.await(2, TimeUnit.SECONDS)).isTrue();
      sub1.get(2, TimeUnit.SECONDS);

      String sub1Payload = sub1Out.toString(StandardCharsets.UTF_8);
      assertThat(sub1Payload)
          .contains("\"kind\":\"tap.displaced\"")
          .contains("\"seq\":null")
          .contains("\"reason\":\"displaced by newer subscriber\"");

      handler.stopAll();
      sub2.get(2, TimeUnit.SECONDS);

      String sub2Payload = sub2Out.toString(StandardCharsets.UTF_8);
      assertThat(sub2Payload).doesNotContain("\"kind\":\"tap.displaced\"");
    } finally {
      handler.stopAll();
      exec.shutdownNow();
    }
  }

  @Test
  void stopAllUnblocksProducerBlockedOnFullTapQueueWithoutInterrupt() throws Exception {
    ActiveTap tap = activeTap(16, 1_000);
    TapHttpHandler handler = new TapHttpHandler(tap);
    for (int i = 0; i < 16; i++) {
      publishWatermark(tap, "fill-" + i);
    }

    ExecutorService exec = Executors.newSingleThreadExecutor();
    CountDownLatch producerStarted = new CountDownLatch(1);
    AtomicBoolean producerInterrupted = new AtomicBoolean(false);
    try {
      Future<?> producer =
          exec.submit(
              () -> {
                producerStarted.countDown();
                publishWatermark(tap, "overflow");
                producerInterrupted.set(Thread.currentThread().isInterrupted());
              });
      assertThat(producerStarted.await(2, TimeUnit.SECONDS)).isTrue();
      Thread.sleep(30);

      handler.stopAll();
      producer.get(1, TimeUnit.SECONDS);
      assertThat(producerInterrupted.get()).isFalse();
    } finally {
      handler.stopAll();
      exec.shutdownNow();
    }
  }

  private static int indexOfKind(List<String> lines, String kind) {
    String needle = "\"kind\":\"" + kind + "\"";
    for (int i = 0; i < lines.size(); i++) {
      if (lines.get(i).contains(needle)) {
        return i;
      }
    }
    return -1;
  }

  private static ActiveTap activeTap(int queueCapacity, int standbyThresholdMs) {
    TapConfig cfg = new TapConfig();
    cfg.setEnabled(true);
    cfg.setQueueCapacity(queueCapacity);
    cfg.setStandbyThresholdMs(standbyThresholdMs);
    return new ActiveTap(cfg, "run-tap-test", "src-tap-test");
  }

  private static void publishWatermark(ActiveTap tap, String token) {
    tap.onWatermarkWritten(Tap.WatermarkLevel.LOW, new WatermarkToken(token));
    tap.onSinkBatchCommit();
  }

  private static class SyntheticTapExchange extends HttpExchange {
    private final String method;
    private final URI uri;
    private final Headers requestHeaders = new Headers();
    private final Headers responseHeaders = new Headers();
    private final OutputStream responseBody;
    private final CountDownLatch onCloseLatch;
    private final CountDownLatch onHeadersLatch;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private int statusCode = -1;

    SyntheticTapExchange(String method, String rawUri, OutputStream responseBody) {
      this(method, rawUri, responseBody, null, null);
    }

    SyntheticTapExchange(
        String method, String rawUri, OutputStream responseBody, CountDownLatch onCloseLatch) {
      this(method, rawUri, responseBody, onCloseLatch, null);
    }

    SyntheticTapExchange(
        String method,
        String rawUri,
        OutputStream responseBody,
        CountDownLatch onCloseLatch,
        CountDownLatch onHeadersLatch) {
      this.method = method;
      this.uri = URI.create(rawUri);
      this.responseBody = responseBody;
      this.onCloseLatch = onCloseLatch;
      this.onHeadersLatch = onHeadersLatch;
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
      closed.set(true);
      if (onCloseLatch != null) {
        onCloseLatch.countDown();
      }
    }

    @Override
    public InputStream getRequestBody() {
      return new ByteArrayInputStream(new byte[0]);
    }

    @Override
    public OutputStream getResponseBody() {
      return responseBody;
    }

    @Override
    public void sendResponseHeaders(int rCode, long responseLength) {
      this.statusCode = rCode;
      if (onHeadersLatch != null) {
        onHeadersLatch.countDown();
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
