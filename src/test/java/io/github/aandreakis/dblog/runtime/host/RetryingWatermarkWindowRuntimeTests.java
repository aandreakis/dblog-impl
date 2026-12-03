package io.github.aandreakis.dblog.runtime.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.adapter.api.ChunkReadWithWindowWork;
import io.github.aandreakis.dblog.adapter.api.ChunkReadWork;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowResult;
import io.github.aandreakis.dblog.adapter.api.WatermarkWindowRuntime;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class RetryingWatermarkWindowRuntimeTests {

  @Test
  void aReadThatReopensTheRuntimeReturnsAnEmptyPollAndTheReopenedLogStaysIntact() throws Exception {
    TestTransaction first = new TestTransaction("tx-1", 1);
    TestTransaction second = new TestTransaction("tx-2", 2);
    FakeHandle lost = new FakeHandle("run-1", List.of());
    lost.failNextRead = new SQLNonTransientConnectionException("connection lost", "08006");
    // The reopened runtime restarts the log from the last checkpoint.
    FakeHandle reopened = new FakeHandle("run-2", List.of(first, second));

    try (RetryingWatermarkWindowRuntime<TestTransaction, FakeHandle> runtime =
        new RetryingWatermarkWindowRuntime<>(
            "PostgreSQL", new SimpleMeterRegistry(), lost, Duration.ofMillis(1), () -> reopened)) {

      assertThat(runtime.readPendingTransaction())
          .as("the read that reopened the runtime must not hand out data of the new run")
          .isEmpty();
      assertThat(runtime.currentRunId()).isEqualTo("run-2");
      assertThat(lost.closed).isTrue();
      assertThat(reopened.reads).isZero();

      assertThat(runtime.readPendingTransaction()).contains(first);
      assertThat(runtime.readPendingTransaction()).contains(second);
    }
  }

  @Test
  void aHardFailureDuringAReadIsNotRetried() {
    FakeHandle handle = new FakeHandle("run-1", List.of());
    handle.failNextRead =
        new SQLNonTransientConnectionException("password authentication failed", "28P01");
    RetryingWatermarkWindowRuntime<TestTransaction, FakeHandle> runtime =
        new RetryingWatermarkWindowRuntime<>(
            "PostgreSQL",
            new SimpleMeterRegistry(),
            handle,
            Duration.ofMillis(1),
            () -> {
              throw new AssertionError("a hard failure must not reopen the runtime");
            });

    assertThatThrownBy(runtime::readPendingTransaction)
        .isInstanceOf(SQLException.class)
        .hasMessageContaining("password authentication failed");
  }

  @Test
  void currentRunIdReturnsNullInsteadOfNpeWhenHardReopenLeavesNoActiveHandle() {
    FakeHandle handle = new FakeHandle("run-1", List.of());
    handle.failNextRead = new SQLNonTransientConnectionException("connection lost", "08006");
    RetryingWatermarkWindowRuntime<TestTransaction, FakeHandle> runtime =
        new RetryingWatermarkWindowRuntime<>(
            "PostgreSQL",
            new SimpleMeterRegistry(),
            handle,
            Duration.ofMillis(1),
            () -> {
              throw new SQLNonTransientConnectionException("password authentication failed", "28P01");
            });

    assertThatThrownBy(runtime::readPendingTransaction)
        .isInstanceOf(SQLException.class)
        .hasMessageContaining("password authentication failed");
    assertThat(handle.closed).isTrue();
    assertThat(runtime.currentRunId()).isNull();
  }

  @Test
  void subsequentOperationsAfterHardReopenFailureThrowIllegalStateExceptionNotNullPointerException() {
    FakeHandle handle = new FakeHandle("run-1", List.of());
    handle.failNextRead = new SQLNonTransientConnectionException("connection lost", "08006");
    SQLException hardReopenFailure =
        new SQLNonTransientConnectionException("logical slot is missing", "42704");
    RetryingWatermarkWindowRuntime<TestTransaction, FakeHandle> runtime =
        new RetryingWatermarkWindowRuntime<>(
            "PostgreSQL",
            new SimpleMeterRegistry(),
            handle,
            Duration.ofMillis(1),
            () -> {
              throw hardReopenFailure;
            });

    assertThatThrownBy(runtime::readPendingTransaction).isSameAs(hardReopenFailure);

    assertThatThrownBy(runtime::readPendingTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no active handle")
        .hasCause(hardReopenFailure);
    assertThatThrownBy(
            () ->
                runtime.executeChunkRead(
                    new TableId("source", "public", "widgets"), null, reader -> "ok"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no active handle")
        .hasCause(hardReopenFailure);
    assertThatThrownBy(
            () ->
                runtime.executeChunkReadInWatermarkWindow(
                    new TableId("source", "public", "widgets"),
                    null,
                    (reader, window) -> "ok"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no active handle")
        .hasCause(hardReopenFailure);
    assertThatThrownBy(runtime::currentCapturedSchemas)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no active handle")
        .hasCause(hardReopenFailure);
  }

  @Test
  void acknowledgeDoesNotReplayStaleHandleTransactionOntoReopenedHandle() throws Exception {
    TestTransaction staleTx = new TestTransaction("tx-500", 500);
    FakeHandle handle1 = new FakeHandle("run-1", List.of());
    handle1.failNextAcknowledge = new SQLNonTransientConnectionException("connection lost", "08006");
    FakeHandle handle2 = new FakeHandle("run-2", List.of());

    try (RetryingWatermarkWindowRuntime<TestTransaction, FakeHandle> runtime =
        new RetryingWatermarkWindowRuntime<>(
            "PostgreSQL", new SimpleMeterRegistry(), handle1, Duration.ofMillis(1), () -> handle2)) {

      runtime.acknowledge(staleTx);

      assertThat(handle1.closed).isTrue();
      assertThat(runtime.currentRunId()).isEqualTo("run-2");
      assertThat(handle2.acknowledged)
          .as("reopened handle must not receive stale handle_1 acknowledge replay")
          .isEmpty();
    }
  }

  @Test
  @Timeout(value = 3, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void currentHandleAndStatusReadsAreLockFreeDuringReconnectAndCloseInterruptsPromptly()
      throws Exception {
    CountDownLatch enteredSleep = new CountDownLatch(1);
    FakeHandle initial = new FakeHandle("run-1", List.of());
    initial.failNextRead = new SQLNonTransientConnectionException("connection lost", "08006");
    FakeHandle lateOpened = new FakeHandle("run-late", List.of());

    RetryingRuntimeReadSupport<FakeHandle> support =
        new RetryingRuntimeReadSupport<>(
            new SimpleMeterRegistry(),
            "PostgreSQL",
            initial,
            Duration.ofSeconds(30),
            () -> lateOpened,
            RuntimeFailureClassifier::classifySource,
            RetryingRuntimeReadSupport.RetryObserver.noop(),
            duration -> {
              enteredSleep.countDown();
              Thread.sleep(duration.toMillis());
            });

    AtomicReference<Throwable> readFailure = new AtomicReference<>();
    Thread reader =
        new Thread(
            () -> {
              try {
                support.readOrReopen(FakeHandle::readPendingTransaction, Optional.empty());
              } catch (Throwable failure) {
                readFailure.set(failure);
              }
            },
            "retrying-read-thread");
    reader.start();

    assertThat(enteredSleep.await(5, TimeUnit.SECONDS)).isTrue();

    // Lock-free inspection must return immediately while reconnect is sleeping.
    long inspectStart = System.nanoTime();
    assertThat(support.currentHandle()).isNull();
    long inspectMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - inspectStart);
    assertThat(inspectMillis).isLessThan(500L);

    // close() must not block on the 30s reconnect sleep and must interrupt the reconnecting thread.
    long closeStart = System.nanoTime();
    support.close();
    long closeMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStart);
    assertThat(closeMillis).isLessThan(1_000L);

    reader.join(3_000);
    assertThat(reader.isAlive()).isFalse();
    assertThat(readFailure.get()).isInstanceOf(SQLException.class);
    assertThat(lateOpened.closed).isFalse();
  }

  @Test
  @Timeout(value = 3, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void closeWhileOpenerIsInFlightClosesAndDiscardsNewlyOpenedHandle() throws Exception {
    CountDownLatch enteredOpener = new CountDownLatch(1);
    CountDownLatch allowOpenerReturn = new CountDownLatch(1);
    FakeHandle initial = new FakeHandle("run-1", List.of());
    initial.failNextRead = new SQLNonTransientConnectionException("connection lost", "08006");
    FakeHandle lateOpened = new FakeHandle("run-late", List.of());

    RetryingRuntimeReadSupport<FakeHandle> support =
        new RetryingRuntimeReadSupport<>(
            new SimpleMeterRegistry(),
            "PostgreSQL",
            initial,
            Duration.ofMillis(1),
            () -> {
              enteredOpener.countDown();
              // Simulate a driver open() that ignores interrupt and finishes returning a handle.
              while (true) {
                try {
                  allowOpenerReturn.await();
                  break;
                } catch (InterruptedException ignored) {
                  // Intentionally ignore to exercise post-open closed check.
                }
              }
              return lateOpened;
            },
            RuntimeFailureClassifier::classifySource,
            RetryingRuntimeReadSupport.RetryObserver.noop(),
            duration -> {});

    AtomicReference<Throwable> readFailure = new AtomicReference<>();
    Thread reader =
        new Thread(
            () -> {
              try {
                support.readOrReopen(FakeHandle::readPendingTransaction, Optional.empty());
              } catch (Throwable failure) {
                readFailure.set(failure);
              }
            },
            "retrying-opener-thread");
    reader.start();

    assertThat(enteredOpener.await(5, TimeUnit.SECONDS)).isTrue();
    support.close();
    allowOpenerReturn.countDown();

    reader.join(3_000);
    assertThat(reader.isAlive()).isFalse();
    assertThat(readFailure.get()).isInstanceOf(SQLException.class);
    assertThat(support.currentHandle()).isNull();
    assertThat(lateOpened.closed)
        .as("handle returned by opener after close() must be closed and never installed")
        .isTrue();
  }

  private record TestTransaction(String transactionId, int ordinal)
      implements SourceTransaction<Position> {
    @Override
    public Position checkpointPosition() {
      return new Position(ordinal);
    }

    @Override
    public Instant commitTimestamp() {
      return Instant.parse("2026-10-06T00:00:00Z");
    }

    @Override
    public List<ChangeEvent> events() {
      return List.of();
    }
  }

  private record Position(int ordinal) implements SourcePosition {
    @Override
    public String displayValue() {
      return "position:" + ordinal;
    }
  }

  private static final class FakeHandle implements WatermarkWindowRuntime<TestTransaction> {
    private final String runId;
    private final Deque<TestTransaction> transactions;
    private final List<TestTransaction> acknowledged = new ArrayList<>();
    private SQLException failNextRead;
    private SQLException failNextAcknowledge;
    private int reads;
    private boolean closed;

    private FakeHandle(String runId, List<TestTransaction> transactions) {
      this.runId = runId;
      this.transactions = new ArrayDeque<>(transactions);
    }

    @Override
    public <T> T executeChunkRead(TableId table, SourceChunkReader reader, ChunkReadWork<T> work) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> WatermarkWindowResult<T> executeChunkReadInWatermarkWindow(
        TableId table, SourceChunkReader reader, ChunkReadWithWindowWork<T> work) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Optional<TestTransaction> readPendingTransaction() throws SQLException {
      if (failNextRead != null) {
        SQLException failure = failNextRead;
        failNextRead = null;
        throw failure;
      }
      reads++;
      return Optional.ofNullable(transactions.pollFirst());
    }

    @Override
    public void acknowledge(TestTransaction transaction) throws SQLException {
      if (failNextAcknowledge != null) {
        SQLException failure = failNextAcknowledge;
        failNextAcknowledge = null;
        throw failure;
      }
      acknowledged.add(transaction);
    }

    @Override
    public String currentRunId() {
      return runId;
    }

    @Override
    public void close() {
      closed = true;
    }
  }
}
