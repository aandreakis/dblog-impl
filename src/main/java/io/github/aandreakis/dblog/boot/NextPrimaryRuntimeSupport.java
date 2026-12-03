package io.github.aandreakis.dblog.boot;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.SourceAdapter;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.config.DbLogProperties;
import io.github.aandreakis.dblog.controlplane.http.ControlPlaneHttpServer;
import io.github.aandreakis.dblog.runtime.bootstrap.DbLogApplication;
import io.github.aandreakis.dblog.runtime.bootstrap.RelationalRuntimeStack;
import io.github.aandreakis.dblog.runtime.bootstrap.StartupCheckRunner;
import io.github.aandreakis.dblog.runtime.observer.DbLogRuntimeObservability;
import io.github.aandreakis.dblog.sink.api.ChangeEventSink;
import io.github.aandreakis.dblog.sink.api.ConfiguredChangeEventSinkFactory;
import io.github.aandreakis.dblog.tap.ActiveTap;
import io.github.aandreakis.dblog.tap.NoopTap;
import io.github.aandreakis.dblog.tap.Tap;
import io.github.aandreakis.dblog.tap.TapHttpHandler;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

final class NextPrimaryRuntimeSupport {
  private static final Duration DEFAULT_SHUTDOWN_GRACE_PERIOD = Duration.ofSeconds(10);
  private static final Duration SHUTDOWN_POST_INTERRUPT_WAIT = Duration.ofSeconds(2);

  private final SourceAdapterRegistry adapterRegistry;
  private final PrintStream out;
  private final Tap tap;
  private final Consumer<Thread> shutdownHookRegistrar;
  private final Consumer<Thread> shutdownHookRemover;
  private final Duration shutdownGracePeriod;

  NextPrimaryRuntimeSupport(SourceAdapterRegistry adapterRegistry, PrintStream out) {
    this(adapterRegistry, out, NoopTap.INSTANCE);
  }

  NextPrimaryRuntimeSupport(SourceAdapterRegistry adapterRegistry, PrintStream out, Tap tap) {
    this(
        adapterRegistry,
        out,
        tap,
        Runtime.getRuntime()::addShutdownHook,
        Runtime.getRuntime()::removeShutdownHook,
        DEFAULT_SHUTDOWN_GRACE_PERIOD);
  }

  NextPrimaryRuntimeSupport(
      SourceAdapterRegistry adapterRegistry,
      PrintStream out,
      Tap tap,
      Consumer<Thread> shutdownHookRegistrar,
      Consumer<Thread> shutdownHookRemover) {
    this(
        adapterRegistry,
        out,
        tap,
        shutdownHookRegistrar,
        shutdownHookRemover,
        DEFAULT_SHUTDOWN_GRACE_PERIOD);
  }

  NextPrimaryRuntimeSupport(
      SourceAdapterRegistry adapterRegistry,
      PrintStream out,
      Tap tap,
      Consumer<Thread> shutdownHookRegistrar,
      Consumer<Thread> shutdownHookRemover,
      Duration shutdownGracePeriod) {
    this.adapterRegistry = Objects.requireNonNull(adapterRegistry, "adapterRegistry");
    this.out = Objects.requireNonNull(out, "out");
    this.tap = Objects.requireNonNull(tap, "tap");
    this.shutdownHookRegistrar =
        Objects.requireNonNull(shutdownHookRegistrar, "shutdownHookRegistrar");
    this.shutdownHookRemover = Objects.requireNonNull(shutdownHookRemover, "shutdownHookRemover");
    this.shutdownGracePeriod = Objects.requireNonNull(shutdownGracePeriod, "shutdownGracePeriod");
    if (this.shutdownGracePeriod.isZero() || this.shutdownGracePeriod.isNegative()) {
      throw new IllegalArgumentException("shutdownGracePeriod must be > 0");
    }
  }

  NextPrimaryApplication.SinkResources buildSinkResources(
      DbLogProperties properties,
      RelationalSourceConfig sourceConfig) {
    var boundProperties = Objects.requireNonNull(properties, "properties");
    RelationalSourceConfig requiredSourceConfig =
        Objects.requireNonNull(sourceConfig, "sourceConfig");
    MeterRegistry meterRegistry =
        boundProperties.getObservability().isMetricsEnabled() ? new SimpleMeterRegistry() : null;
    DbLogRuntimeObservability observability = new DbLogRuntimeObservability();
    ChangeEventSink sink =
        ConfiguredChangeEventSinkFactory.configuredChangeEventSink(
            boundProperties, requiredSourceConfig, meterRegistry, observability);
    return new NextPrimaryApplication.SinkResources(sink, meterRegistry, observability);
  }

  void runRuntimeDefault(NextPrimaryApplication.RuntimeLaunchContext context) throws Exception {
    if (tap instanceof ActiveTap && !context.controlPlane().enabled()) {
      // Same rule as the Spring tap bean, for callers that construct this class directly.
      throw new IllegalStateException(
          "dblog.tap.enabled=true requires dblog.control-plane.enabled=true: the tap stream is"
              + " served only by the control plane, and without a reader the tap queue fills and"
              + " blocks the pump. Enable the control plane or set dblog.tap.enabled=false.");
    }
    SourceAdapter adapter = context.adapterRegistry().require(context.adapterKey());
    // ConfiguredChangeEventSinkFactory.withTap returns the sink unchanged when tap is NoopTap, so
    // no branching here. The single dispatch between NoopTap/ActiveTap lives in the Spring
    // @Bean that produced {@code tap}. Everything below uses the injected instance.
    ChangeEventSink effectiveSink = ConfiguredChangeEventSinkFactory.withTap(context.sink(), tap);
    CountDownLatch shutdownFinished = new CountDownLatch(1);
    try {
      try (DbLogApplication<?> application =
          DbLogApplication.open(
              "runtime",
              adapter,
              context.sourceConfig(),
              context.stateStore(),
              null,
              effectiveSink,
              context.chunkSize(),
              context.transactionWaitTimeout(),
              context.maxWindowDuration(),
              context.maxConsecutiveWindowTimeouts(),
              context.checkpointFlushPolicy(),
              context.heartbeatInterval(),
              context.meterRegistry(),
              context.observability(),
              DbLogApplication.ControlPlaneEventCaptureOptions.defaults(),
              tap)) {
        ControlPlaneHttpServer server = null;
        Integer publishedBoundPort = null;
        Object publishedPortFileKey = null;
        Thread shutdownHook = null;
        try {
          if (context.controlPlane().enabled()) {
            server =
                application.controlPlaneServer(
                    context.controlPlane().host(),
                    context.controlPlane().port(),
                    context.controlPlane().allowNonLoopback(),
                    context.controlPlane().allowedHosts(),
                    context.controlPlane().executorMaxThreads(),
                    context.controlPlane().executorQueueCapacity(),
                    context.controlPlane().maxRequestBodyBytes());
            server.attachTap(new TapHttpHandler(tap));
            server.start();
            int boundPort = server.boundPort();
            publishedPortFileKey =
                publishBoundPortFile(context.controlPlane().portFile(), boundPort);
            publishedBoundPort = boundPort;
          }
          ControlPlaneHttpServer serverRef = server;
          Thread pumpThread = Thread.currentThread();
          AtomicBoolean shutdownRequested = new AtomicBoolean(false);
          shutdownHook =
              new Thread(
                  () -> {
                    shutdownRequested.set(true);
                    application.stack().requestPump().requestStop();
                    application.stack().session().sink().requestStop();
                    if (serverRef != null) {
                      serverRef.stop();
                    }
                    try {
                      if (!shutdownFinished.await(
                          shutdownGracePeriod.toNanos(), TimeUnit.NANOSECONDS)) {
                        pumpThread.interrupt();
                        shutdownFinished.await(
                            SHUTDOWN_POST_INTERRUPT_WAIT.toNanos(), TimeUnit.NANOSECONDS);
                      }
                    } catch (InterruptedException interrupted) {
                      Thread.currentThread().interrupt();
                    }
                  },
                  "dblog-next-runtime-shutdown");
          shutdownHookRegistrar.accept(shutdownHook);
          try {
            runRequestLoop(application.stack());
          } catch (Exception | Error failure) {
            if (shutdownRequested.get() && isInterruptDrivenShutdown(failure)) {
              if ("FAILED_CLOSED".equals(context.observability().sinkStatus().state())) {
                context.observability().sinkInactive();
              }
              if ("FAILED_CLOSED".equals(context.observability().sourceStatus().state())) {
                context.observability().sourceInactive();
              }
              return;
            }
            context
                .observability()
                .runtimeFailed("runtime", context.adapterKey(), failure, context.meterRegistry());
            throw failure;
          }
        } finally {
          deleteBoundPortFile(
              context.controlPlane().portFile(), publishedBoundPort, publishedPortFileKey);
          if (server != null) {
            server.stop();
          }
          if (shutdownHook != null) {
            try {
              shutdownHookRemover.accept(shutdownHook);
            } catch (IllegalStateException ignored) {
              // JVM is already shutting down.
            }
          }
          // Clear any residual interrupt flag before leaving try-with-resources so
          // application.close(), H2RuntimeStateStore.close(), and NdjsonChangeEventSink.close()
          // never hit ClosedByInterruptException during clean shutdown.
          Thread.interrupted();
        }
      }
    } finally {
      shutdownFinished.countDown();
    }
  }

  void runStartupCheckDefault(NextPrimaryApplication.StartupCheckLaunchContext context)
      throws Exception {
    StartupCheckRunner runner = new StartupCheckRunner(adapterRegistry);
    StartupCheckRunner.StartupCheckResult result =
        runner.run(
            new StartupCheckRunner.StartupCheckRequest(
                context.adapterKey(), context.sourceConfig(), context.stateStore(), context.sink()));
    out.println(
        "startup-check adapter="
            + result.adapterKey()
            + " sourceId="
            + result.sourceId()
            + " liveSchemas="
            + result.liveSchemaCount()
            + " contractSchemas="
            + result.contractSchemaCount()
            + " loadedCheckpoint="
            + (result.loadedCheckpointDisplayValue() == null
                ? ""
                : result.loadedCheckpointDisplayValue()));
  }

  private static <TX extends SourceTransaction<?>> void runRequestLoop(
      RelationalRuntimeStack<TX> stack)
      throws Exception {
    stack.requestPump().runUntilStopped(stack.coordinator(), "runtime-streaming");
  }

  private static boolean isInterruptDrivenShutdown(Throwable failure) {
    if (Thread.currentThread().isInterrupted()) {
      return true;
    }
    if (failure == null) {
      return false;
    }
    ArrayDeque<Throwable> pending = new ArrayDeque<>();
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    pending.add(failure);
    while (!pending.isEmpty()) {
      Throwable current = pending.removeFirst();
      if (!visited.add(current)) {
        continue;
      }
      if (current instanceof InterruptedException
          || ConfiguredChangeEventSinkFactory.isStopRequestedFailure(current)) {
        return true;
      }
      if (current.getCause() != null) {
        pending.add(current.getCause());
      }
      for (Throwable suppressed : current.getSuppressed()) {
        if (suppressed != null) {
          pending.add(suppressed);
        }
      }
    }
    return false;
  }

  /**
   * Writes the bound control-plane port to {@code portFile} so external supervisors can discover
   * an OS-assigned port (typical when {@code dblog.control-plane.port=0}). Writes to a unique
   * sibling {@code .tmp} file then atomically renames into place so a concurrent reader either sees
   * the old contents or the full new contents, never a partial value. Returns the file key (inode
   * identity on POSIX filesystems) captured immediately after rename, or {@code null} when
   * unavailable.
   */
  static Object publishBoundPortFile(Path portFile, int boundPort) throws Exception {
    if (portFile == null) {
      return null;
    }
    Path absolute = portFile.toAbsolutePath().normalize();
    Path parent = absolute.getParent();
    if (parent != null) {
      Files.createDirectories(parent);
    }
    Path temp =
        Files.createTempFile(
            parent != null ? parent : Path.of("."),
            absolute.getFileName().toString() + ".",
            ".tmp");
    boolean moved = false;
    try {
      Files.writeString(temp, Integer.toString(boundPort));
      try {
        Files.move(temp, absolute, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (Exception ex) {
        // ATOMIC_MOVE may not be supported on every filesystem, fall back to a non-atomic replace.
        Files.move(temp, absolute, StandardCopyOption.REPLACE_EXISTING);
      }
      moved = true;
      try {
        return Files.readAttributes(absolute, BasicFileAttributes.class).fileKey();
      } catch (Exception ignored) {
        return null;
      }
    } finally {
      if (!moved) {
        try {
          Files.deleteIfExists(temp);
        } catch (Exception ignored) {
          // Best-effort cleanup of temp file.
        }
      }
    }
  }

  /**
   * Deletes {@code portFile} only if it still matches the exact port written by this process.
   */
  static void deleteBoundPortFile(Path portFile, Integer expectedBoundPort) {
    deleteBoundPortFile(portFile, expectedBoundPort, null);
  }

  /**
   * Deletes {@code portFile} only if it still matches both the captured inode file key (when
   * available) and the exact port text written by this process, so a shutting-down process never
   * removes a live port file replaced by a newer process even when reusing the same port number.
   */
  static void deleteBoundPortFile(
      Path portFile, Integer expectedBoundPort, Object expectedFileKey) {
    if (portFile == null || expectedBoundPort == null) {
      return;
    }
    Path absolute = portFile.toAbsolutePath().normalize();
    try {
      if (!Files.exists(absolute)) {
        return;
      }
      if (expectedFileKey != null) {
        Object currentFileKey =
            Files.readAttributes(absolute, BasicFileAttributes.class).fileKey();
        if (!expectedFileKey.equals(currentFileKey)) {
          return;
        }
      }
      String currentContent = Files.readString(absolute).trim();
      if (!Integer.toString(expectedBoundPort).equals(currentContent)) {
        return;
      }
      Files.deleteIfExists(absolute);
    } catch (Exception ignored) {
      // Best-effort cleanup, leave the file alone if another process replaced or removed it.
    }
  }
}
