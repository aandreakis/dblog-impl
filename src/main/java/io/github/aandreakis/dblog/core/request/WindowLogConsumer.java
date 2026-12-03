package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.TableId;
import java.util.ArrayList;
import java.util.List;

/**
 * Sink-agnostic callback invoked per committed source transaction inside an open dump or
 * targeted-repair watermark window whenever {@link WindowTransactionWaiter#reconcileUntilHigh}
 * drains non-empty pre-{@code HIGH} {@code LOG} events.
 *
 * <p>Live runtime loops flush each transaction directly to the sink without advancing
 * {@code STREAM_CHECKPOINT} or acknowledging the source replication slot. Checkpoints advance only
 * after {@code HIGH} arrives, surviving {@code SELECT} rows flush, and local dump progress commits.
 */
@FunctionalInterface
public interface WindowLogConsumer<TX extends SourceTransaction<?>> {
  void onInWindowLogTransaction(
      String requestId, TableId activeTableId, TX transaction, List<ChangeEvent> logEvents);

  /**
   * Buffering consumer used only by direct no-pump overloads (such as test and inspection-mode
   * callers invoking {@code coordinateNextBatch()} directly) so they receive all window events in
   * the returned batch outcome instead of dropping pre-{@code HIGH} {@code LOG} events.
   */
  final class Buffering<TX extends SourceTransaction<?>> implements WindowLogConsumer<TX> {
    private final List<ChangeEvent> buffered = new ArrayList<>();

    @Override
    public void onInWindowLogTransaction(
        String requestId, TableId activeTableId, TX transaction, List<ChangeEvent> logEvents) {
      buffered.addAll(logEvents);
    }

    public List<ChangeEvent> snapshot() {
      return buffered.isEmpty() ? List.of() : List.copyOf(buffered);
    }

    public List<ChangeEvent> combineWithFinal(List<ChangeEvent> finalBatchEvents) {
      if (buffered.isEmpty()) {
        return finalBatchEvents;
      }
      List<ChangeEvent> combined = new ArrayList<>(buffered.size() + finalBatchEvents.size());
      combined.addAll(buffered);
      combined.addAll(finalBatchEvents);
      return List.copyOf(combined);
    }
  }
}
