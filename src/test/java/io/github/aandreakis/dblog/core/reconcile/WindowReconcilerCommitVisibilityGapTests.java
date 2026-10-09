package io.github.aandreakis.dblog.core.reconcile;

import static io.github.aandreakis.dblog.support.NextTestFixtures.logDelete;
import static io.github.aandreakis.dblog.support.NextTestFixtures.logUpdate;
import static io.github.aandreakis.dblog.support.NextTestFixtures.row;
import static io.github.aandreakis.dblog.support.NextTestFixtures.schema;
import static io.github.aandreakis.dblog.support.NextTestFixtures.watermark;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.tap.NoopTap;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * PostgreSQL commit-visibility gap, core level.
 *
 * <p>On a PostgreSQL primary a transaction reaches the logical stream once its commit record is
 * flushed, but new snapshots see it only after it leaves the ProcArray. A transaction whose commit
 * record precedes the low watermark can therefore be missing from the chunk read. The runtime does
 * not read the log between the start of the window and the opening of the reconciliation session,
 * so every event a session sees comes after that pause position. A chunk row whose key is changed
 * by such an event must not survive, even when the event arrives before the low watermark.
 */
class WindowReconcilerCommitVisibilityGapTests {

  @Test
  void updateReadAfterThePauseButBeforeTheLowWatermarkRemovesTheChunkRow() {
    TableSchema schema = schema();
    // The read missed the update (still invisible to its snapshot) and returned the old value.
    Chunk chunk = staleChunk(schema);
    WatermarkWindow window = new WatermarkWindow(new WatermarkToken("lw"), new WatermarkToken("hw"));

    List<ChangeEvent> emitted =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                window,
                List.of(
                    logUpdate(schema.tableId(), "5", "customer-5-v2", 1),
                    watermark(schema.tableId(), "lw"),
                    watermark(schema.tableId(), "hw")))
            .emittedEvents();

    assertThat(selectRowsFor(emitted, "5"))
        .as("the chunk row for key 5 predates the update emitted before it and must be dropped")
        .isEmpty();
    assertThat(selectRowsFor(emitted, "6")).hasSize(1);
  }

  @Test
  void deleteReadAfterThePauseButBeforeTheLowWatermarkRemovesTheChunkRow() {
    TableSchema schema = schema();
    Chunk chunk = staleChunk(schema);
    WatermarkWindow window = new WatermarkWindow(new WatermarkToken("lw"), new WatermarkToken("hw"));

    List<ChangeEvent> emitted =
        new WindowReconciler(NoopTap.INSTANCE)
            .reconcile(
                chunk,
                window,
                List.of(
                    logDelete(schema.tableId(), "5", 1),
                    watermark(schema.tableId(), "lw"),
                    watermark(schema.tableId(), "hw")))
            .emittedEvents();

    assertThat(selectRowsFor(emitted, "5"))
        .as("the chunk row for key 5 would bring back a row the delete removed")
        .isEmpty();
    assertThat(selectRowsFor(emitted, "6")).hasSize(1);
  }

  private static Chunk staleChunk(TableSchema schema) {
    return Chunk.fromMapRows(
        "job-1",
        schema.tableId().displayName(),
        schema,
        null,
        List.of(row("5", "customer-5"), row("6", "customer-6")),
        "6",
        false);
  }

  private static List<ChangeEvent> selectRowsFor(List<ChangeEvent> emitted, String id) {
    return emitted.stream()
        .filter(event -> event.captureOrigin() == CaptureOrigin.SELECT)
        .filter(event -> id.equals(String.valueOf(event.primaryKey().get("id"))))
        .toList();
  }
}
