package io.github.aandreakis.dblog.runtime.sql;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class QueueBackedStreamingSessionTests {
  @Test
  void enqueuesAcknowledgesAndTracksCapturedSchemas() {
    TableSchema schema =
        TableSchema.create(
            new TableId("sourceA", "appdb", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));
    AtomicReference<TestPosition> persisted = new AtomicReference<>();
    QueueBackedStreamingSession<TestTransaction, TestPosition> session =
        new QueueBackedStreamingSession<>(
            "mysql",
            4,
            List.of(schema),
            persisted::set,
            TestTransaction::checkpointPosition,
            new TestPosition("cp:0"));

    assertThat(session.lastAcknowledgedCheckpointDisplayValue()).isEqualTo("cp:0");
    assertThat(session.acknowledgedPositions()).containsExactly(new TestPosition("cp:0"));
    assertThat(session.acknowledgedCount()).isZero();

    TestTransaction transaction =
        new TestTransaction("tx-1", new TestPosition("cp:1"), List.of());
    session.enqueue(transaction);

    assertThat(session.pendingTransactionCount()).isEqualTo(1);
    assertThat(session.readPendingTransaction()).contains(transaction);
    assertThat(session.pendingTransactionCount()).isZero();

    session.acknowledge(transaction);
    assertThat(persisted.get()).isEqualTo(new TestPosition("cp:1"));
    assertThat(session.lastAcknowledgedCheckpointDisplayValue()).isEqualTo("cp:1");
    assertThat(session.acknowledgedPositions()).containsExactly(new TestPosition("cp:1"));
    assertThat(session.acknowledgedCount()).isEqualTo(1L);
    assertThat(session.sourceFlowControlSnapshot().mode())
        .isEqualTo(SourceFlowControlSnapshot.Mode.BOUNDED_QUEUE);
    assertThat(session.currentCapturedSchemas()).containsExactly(schema);
  }

  @Test
  void retainsOnlyLatestAcknowledgedCheckpoint() {
    TableSchema schema =
        TableSchema.create(
            new TableId("sourceA", "appdb", "widgets"),
            List.of(
                new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false),
                new ColumnDefinition("name", "varchar(255)", NeutralColumnType.STRING, false, true)),
            Instant.parse("2026-04-11T00:00:00Z"));
    QueueBackedStreamingSession<TestTransaction, TestPosition> session =
        new QueueBackedStreamingSession<>(
            "mysql",
            4,
            List.of(schema),
            ignored -> {},
            TestTransaction::checkpointPosition,
            null);

    session.acknowledge(new TestTransaction("tx-1", new TestPosition("cp:1"), List.of()));
    session.acknowledge(new TestTransaction("tx-2", new TestPosition("cp:2"), List.of()));

    assertThat(session.acknowledgedPositions()).containsExactly(new TestPosition("cp:2"));
    assertThat(session.lastAcknowledgedCheckpointDisplayValue()).isEqualTo("cp:2");
    assertThat(session.acknowledgedCount()).isEqualTo(2L);
  }

  @Test
  void publishesCrossThreadStatusFieldsWithVolatileVisibilityAndConsistentSchemaCounts()
      throws Exception {
    for (String fieldName : List.of("capturedSchemasView", "lastAcknowledged", "acknowledgedCount")) {
      java.lang.reflect.Field field = QueueBackedStreamingSession.class.getDeclaredField(fieldName);
      assertThat(java.lang.reflect.Modifier.isVolatile(field.getModifiers()))
          .as("field %s must be volatile for cross-thread HTTP inspection visibility", fieldName)
          .isTrue();
    }

    TableSchema initial =
        TableSchema.create(
            new TableId("sourceA", "appdb", "table_0"),
            List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
            Instant.parse("2026-04-11T00:00:00Z"));
    QueueBackedStreamingSession<TestTransaction, TestPosition> session =
        new QueueBackedStreamingSession<>(
            "mysql",
            64,
            List.of(initial),
            ignored -> {},
            TestTransaction::checkpointPosition,
            null);

    java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean(false);
    AtomicReference<Throwable> readerFailure = new AtomicReference<>();
    Thread reader =
        new Thread(
            () -> {
              long lastCount = 0L;
              try {
                while (!done.get()) {
                  long count = session.acknowledgedCount();
                  assertThat(count).isGreaterThanOrEqualTo(lastCount);
                  lastCount = count;
                  int tableCount = session.capturedTableCount();
                  assertThat(tableCount).isGreaterThanOrEqualTo(1);
                  assertThat(session.currentCapturedSchemas()).isNotEmpty();
                  session.lastAcknowledgedCheckpointDisplayValue();
                  session.acknowledgedPositions();
                }
              } catch (Throwable failure) {
                readerFailure.compareAndSet(null, failure);
              }
            },
            "session-status-reader");
    reader.start();

    for (int i = 1; i <= 200; i++) {
      TableSchema nextSchema =
          TableSchema.create(
              new TableId("sourceA", "appdb", "table_" + i),
              List.of(new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false)),
              Instant.parse("2026-04-11T00:00:00Z"));
      session.updateCapturedSchema(nextSchema);
      session.acknowledge(
          new TestTransaction("tx-" + i, new TestPosition("cp:" + i), List.of()));
    }
    done.set(true);
    reader.join(5000);

    assertThat(readerFailure.get()).isNull();
    assertThat(session.capturedTableCount()).isEqualTo(201);
    assertThat(session.currentCapturedSchemas()).hasSize(201);
    assertThat(session.acknowledgedCount()).isEqualTo(200L);
    assertThat(session.lastAcknowledgedCheckpointDisplayValue()).isEqualTo("cp:200");
  }

  private record TestTransaction(
      String transactionId, TestPosition checkpointPosition, List<ChangeEvent> events)
      implements io.github.aandreakis.dblog.adapter.api.SourceTransaction<TestPosition> {
    @Override
    public Instant commitTimestamp() {
      return Instant.EPOCH;
    }
  }

  private record TestPosition(String displayValue)
      implements SourcePosition, Comparable<TestPosition> {
    @Override
    public int compareTo(TestPosition other) {
      return displayValue.compareTo(other.displayValue);
    }
  }
}
