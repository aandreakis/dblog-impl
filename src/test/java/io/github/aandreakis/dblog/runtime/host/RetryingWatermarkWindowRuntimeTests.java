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
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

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
    private SQLException failNextRead;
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
    public void acknowledge(TestTransaction transaction) {}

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
