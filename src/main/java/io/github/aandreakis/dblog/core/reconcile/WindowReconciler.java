package io.github.aandreakis.dblog.core.reconcile;

import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.PrimaryKeyHash;
import io.github.aandreakis.dblog.core.model.SourcePosition;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import io.github.aandreakis.dblog.core.schema.PrimaryKeyTuple;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.tap.Tap;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Authoritative implementation of the DBLog watermark algorithm for one buffered {@link Chunk}
 * and one active {@link WatermarkWindow}.
 *
 * <p>The reconciler preserves log-event order while suppressing stale snapshot rows that collide
 * with same-table log events applied before the high watermark. Snapshot rows that survive
 * reconciliation are emitted only when the matching high watermark arrives.
 *
 * <h2>Precondition</h2>
 *
 * <p>A session sees only log events read after its window call started: the runtime pauses log
 * reading for the window call (low-watermark write, chunk read, high-watermark write), and the
 * coordinator opens the session right after that call returns, before it reads the log again.
 * The position where log reading paused is the session's <em>pause position</em>; every event the
 * session applies lies after it in log order.
 *
 * <h2>State machine</h2>
 *
 * <p>Two semantic phases keyed off {@code highSeen}; {@code lowSeen} only guards the watermark
 * sequence:
 *
 * <ul>
 *   <li><b>before high</b> — non-watermark events pass through in original order; when an event
 *       targets the <em>same table</em> as the chunk and the same {@link PrimaryKeyHash} as a
 *       buffered snapshot row, that snapshot row is removed from the chunk buffer. This holds for
 *       events before the low watermark as well as between the low and high watermarks: on a
 *       PostgreSQL primary a transaction can reach the log before new snapshots see it, so an
 *       event read after the pause position but before the low watermark may be missing from
 *       the chunk read. Removing the row loses nothing: the event itself is emitted, and every
 *       change the chunk read saw committed before the high watermark, so its event is emitted
 *       no later than the high watermark (before the pause position, or in this window in log
 *       order); the key's last emitted state at the high watermark is therefore at least as new
 *       as the selected row. For a primary-key-mutating {@code UPDATE} whose {@code beforeRow} or
 *       {@code afterRow} carries a key distinct from {@code event.primaryKey()}, both keys are
 *       evicted so neither the old nor the new stale snapshot row can be resurrected at the high
 *       watermark. Changes for other tables never suppress chunk rows.
 *   <li><b>after high</b> — the remaining buffered chunk rows are emitted as {@code UPDATE} events
 *       with {@code captureOrigin=SELECT} at the high watermark, and later events pass through.
 *       If the high watermark has not yet arrived, the chunk remains incomplete and the
 *       completed-chunk checkpoint must not advance.
 * </ul>
 *
 * <h2>Fail-closed watermark sequence rules</h2>
 *
 * <p>Any of the following throw {@link WatermarkSequenceException}:
 *
 * <ul>
 *   <li>a metadata-table change surfaced as anything other than operation {@code WATERMARK},
 *   <li>a watermark event with capture origin other than {@code LOG},
 *   <li>a watermark event that does not target the dedicated metadata table's singleton row
 *       ({@code id = 1}),
 *   <li>a watermark event missing {@code afterRow} or a non-blank {@code token},
 *   <li>low-after-high, duplicate low, high-before-low, or duplicate high for the active chunk,
 *   <li>an unexpected watermark token for the active window, except that
 *       {@link #openSession(Chunk, WatermarkWindow, String)} may drain stale retry/orphan tokens
 *       that carry a non-blank {@code run_id}.
 * </ul>
 *
 * <h2>Memory shape</h2>
 *
 * <p>The reconciler never caches a separate log window. Under streaming coordination
 * ({@link ReconciliationSession#applyAndDrain(List)}), a session retains only the remaining chunk
 * rows keyed by {@link PrimaryKeyHash} (at most {@code chunkSize} entries) and two booleans.
 * {@code emittedEvents} stays empty. Batch-oriented callers that invoke
 * {@link ReconciliationSession#apply(List)} or {@link #reconcile(Chunk, WatermarkWindow, List)}
 * accumulate emitted events in {@code emittedEvents} for inspection via
 * {@link ReconciliationSession#snapshot()}.
 */
public final class WindowReconciler {
  private final Tap tap;

  public WindowReconciler(Tap tap) {
    this.tap = Objects.requireNonNull(tap, "tap");
  }

  public ReconciliationResult reconcile(Chunk chunk, WatermarkWindow window, List<ChangeEvent> logEvents) {
    return reconcile(chunk, window, logEvents, null);
  }

  public ReconciliationResult reconcile(
      Chunk chunk, WatermarkWindow window, List<ChangeEvent> logEvents, String currentRunId) {
    ReconciliationSession session = openSession(chunk, window, currentRunId);
    session.apply(logEvents);
    return session.snapshot();
  }

  /**
   * Open a reconciliation session for one window. The caller must open it right after the window
   * call returns and apply only log events read after that call started (see the class Javadoc's
   * precondition).
   */
  public ReconciliationSession openSession(Chunk chunk, WatermarkWindow window) {
    return new ReconciliationSession(chunk, window, null, tap);
  }

  /**
   * Open a reconciliation session that drains stale watermark tokens carrying any run id. When
   * {@code currentRunId} is non-null, watermark events whose token does not match the active
   * window's low or high are silently dropped as long as they carry a non-blank {@link
   * WatermarkMetadata#RUN_ID_COLUMN}. This covers two recovery cases with one rule:
   *
   * <ul>
   *   <li>Same-session retries after a mid-window failure — the prior attempt's own low/high may
   *       already be replayed from the source log before the new attempt's tokens arrive.
   *   <li>Cross-restart orphans — a prior process left its low or high in {@code
   *       dblog_meta.watermarks}; the source log replays it to this process on resume.
   * </ul>
   *
   * <p>Foreign control rows are not active control signals for the current runtime; same-stream
   * interference detection belongs to the heartbeat path, not the watermark reconciler. Watermark
   * events with a missing or blank run id still fail closed — that is a writer-contract
   * violation, not a recoverable orphan.
   *
   * <p>As for {@link #openSession(Chunk, WatermarkWindow)}, the session must see only log events
   * read after the window call started.
   */
  public ReconciliationSession openSession(
      Chunk chunk, WatermarkWindow window, String currentRunId) {
    return new ReconciliationSession(chunk, window, currentRunId, tap);
  }

  private static void emitRemainingSelectedRows(
      Chunk chunk,
      Map<PrimaryKeyHash, ImmutableRowImage> remaining,
      List<ChangeEvent> emitted,
      SourcePosition sourcePosition) {
    TableSchema schema = chunk.schema();
    for (ImmutableRowImage snapshotRow : remaining.values()) {
      emitted.add(
          new ChangeEvent(
              schema.tableId(),
              OperationType.UPDATE,
              CaptureOrigin.SELECT,
              schema.primaryKeyRow(snapshotRow),
              null,
              snapshotRow,
              sourcePosition,
              null,
              chunk.jobId()));
    }
  }

  private static void requireLogWatermark(ChangeEvent event) {
    if (event.captureOrigin() != CaptureOrigin.LOG) {
      throw new WatermarkSequenceException(
          "watermark event must use LOG capture origin, but was " + event.captureOrigin());
    }
  }

  private static String watermarkToken(ChangeEvent event, TableId watermarkTableId) {
    if (!event.tableId().equals(watermarkTableId)) {
      throw new WatermarkSequenceException(
          "watermark event must use dedicated metadata table %s, but was %s"
              .formatted(watermarkTableId.displayName(), event.tableId().displayName()));
    }
    if (!isSingletonMetadataPrimaryKey(event.primaryKey())) {
      throw new WatermarkSequenceException(
          "watermark event must target exact singleton metadata row %s=%s"
              .formatted(WatermarkMetadata.PRIMARY_KEY_COLUMN, WatermarkMetadata.SINGLETON_ROW_ID));
    }
    if (event.afterRow() == null) {
      throw new WatermarkSequenceException(
          "watermark event is missing afterRow payload for token extraction");
    }
    Object tokenValue = event.afterRow().get(WatermarkMetadata.TOKEN_COLUMN);
    if (tokenValue == null) {
      throw new WatermarkSequenceException(
          "watermark event is missing non-blank token column '" + WatermarkMetadata.TOKEN_COLUMN + "'");
    }
    if (!(tokenValue instanceof String tokenString)) {
      throw new WatermarkSequenceException(
          "watermark token column must be a String, but was " + tokenValue.getClass().getName());
    }
    if (tokenString.isBlank()) {
      throw new WatermarkSequenceException(
          "watermark event is missing non-blank token column '" + WatermarkMetadata.TOKEN_COLUMN + "'");
    }
    return tokenString;
  }

  private static String extractRunId(ChangeEvent event) {
    if (event.afterRow() == null) {
      return null;
    }
    Object runIdValue = event.afterRow().get(WatermarkMetadata.RUN_ID_COLUMN);
    if (runIdValue == null) {
      return null;
    }
    if (!(runIdValue instanceof String runId)) {
      throw new WatermarkSequenceException(
          "watermark run_id column must be a String, but was " + runIdValue.getClass().getName());
    }
    return runId.isBlank() ? null : runId;
  }

  private static boolean isSingletonMetadataPrimaryKey(ImmutableRowImage primaryKey) {
    if (primaryKey.size() != 1 || !primaryKey.containsKey(WatermarkMetadata.PRIMARY_KEY_COLUMN)) {
      return false;
    }
    Object value = primaryKey.get(WatermarkMetadata.PRIMARY_KEY_COLUMN);
    if (value == null) {
      return false;
    }
    if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
      return ((Number) value).longValue() == WatermarkMetadata.SINGLETON_ROW_ID;
    }
    if (value instanceof BigInteger integer) {
      return integer.equals(BigInteger.valueOf(WatermarkMetadata.SINGLETON_ROW_ID));
    }
    if (value instanceof BigDecimal decimal) {
      return decimal.compareTo(BigDecimal.valueOf(WatermarkMetadata.SINGLETON_ROW_ID)) == 0;
    }
    if (value instanceof Float f) {
      return Float.isFinite(f) && f == WatermarkMetadata.SINGLETON_ROW_ID;
    }
    if (value instanceof Double d) {
      return Double.isFinite(d) && d == WatermarkMetadata.SINGLETON_ROW_ID;
    }
    return Long.toString(WatermarkMetadata.SINGLETON_ROW_ID).equals(String.valueOf(value));
  }

  public static final class ReconciliationSession {
    private final Chunk chunk;
    private final WatermarkWindow window;
    private final TableSchema schema;
    private final TableId watermarkTableId;
    private final Map<PrimaryKeyHash, ImmutableRowImage> remainingSnapshotRows;
    private final List<ChangeEvent> emittedEvents;
    private final String currentRunId;
    private final Tap tap;

    private boolean lowSeen;
    private boolean highSeen;

    private ReconciliationSession(Chunk chunk, WatermarkWindow window, String currentRunId, Tap tap) {
      this.chunk = Objects.requireNonNull(chunk, "chunk");
      this.window = Objects.requireNonNull(window, "window");
      this.schema = chunk.schema();
      this.watermarkTableId = WatermarkMetadata.tableIdFor(schema.tableId().databaseName());
      this.remainingSnapshotRows = new LinkedHashMap<>(chunk.rowImagesByPrimaryKeyHashes());
      this.emittedEvents = new ArrayList<>(0);
      this.currentRunId = currentRunId;
      this.tap = Objects.requireNonNull(tap, "tap");
    }

    /**
     * Apply log events in source order. Every event must have been read after this session's
     * window call started; until the high watermark arrives, each non-watermark event removes a
     * buffered chunk row with the same table and primary key.
     */
    public void apply(List<ChangeEvent> logEvents) {
      Objects.requireNonNull(logEvents, "logEvents");
      if (logEvents.isEmpty()) {
        return;
      }
      applyAllInto(logEvents, emittedEvents);
    }

    /**
     * Applies one transaction's events in source order and returns only the events emitted by this
     * call without retaining them in {@code this.emittedEvents}.
     *
     * <p>Used by live streaming window coordination so {@code ReconciliationSession} retains only
     * {@code remainingSnapshotRows} (bounded strictly to {@code chunkSize}).
     */
    public List<ChangeEvent> applyAndDrain(List<ChangeEvent> logEvents) {
      Objects.requireNonNull(logEvents, "logEvents");
      if (logEvents.isEmpty()) {
        return List.of();
      }
      List<ChangeEvent> batchEmitted = new ArrayList<>(logEvents.size());
      applyAllInto(logEvents, batchEmitted);
      return batchEmitted.isEmpty() ? List.of() : List.copyOf(batchEmitted);
    }

    public boolean lowWatermarkSeen() {
      return lowSeen;
    }

    public boolean chunkCompleted() {
      return highSeen;
    }

    public List<ChangeEvent> emittedEvents() {
      return List.copyOf(emittedEvents);
    }

    public ReconciliationResult snapshot() {
      return new ReconciliationResult(
          List.copyOf(emittedEvents), snapshotRemainingAsMaps(), highSeen);
    }

    private void applyAllInto(List<ChangeEvent> logEvents, List<ChangeEvent> targetList) {
      for (ChangeEvent event : logEvents) {
        try {
          applyInto(event, targetList);
        } catch (RuntimeException failure) {
          tap.onError(
              failure.getClass().getSimpleName(),
              failure.getMessage() == null ? "" : failure.getMessage(),
              Map.of(
                  "table", chunk.schema().tableId().displayName(),
                  "event_lsn",
                  event.sourcePosition() == null
                      ? ""
                      : event.sourcePosition().displayValue()));
          throw failure;
        }
      }
    }

    private Map<PrimaryKeyTuple, Map<String, Object>> snapshotRemainingAsMaps() {
      Map<PrimaryKeyTuple, Map<String, Object>> ordered = new LinkedHashMap<>(remainingSnapshotRows.size());
      for (ImmutableRowImage image : remainingSnapshotRows.values()) {
        ordered.put(schema.primaryKeyTupleFor(image), image.asMap());
      }
      return Map.copyOf(ordered);
    }

    private void applyInto(ChangeEvent event, List<ChangeEvent> targetList) {
      if (event.tableId().equals(watermarkTableId)
          && event.operationType() != OperationType.WATERMARK) {
        throw new WatermarkSequenceException(
            "metadata table changes must be surfaced as WATERMARK events: "
                + watermarkTableId.displayName());
      }

      if (event.operationType() == OperationType.WATERMARK) {
        requireLogWatermark(event);
        String token = watermarkToken(event, watermarkTableId);
        if (window.low().value().equals(token)) {
          if (highSeen) {
            throw new WatermarkSequenceException(
                "low watermark arrived after the high watermark for active chunk "
                    + chunk.tableName());
          }
          if (lowSeen) {
            throw new WatermarkSequenceException(
                "duplicate low watermark for active chunk " + chunk.tableName());
          }
          lowSeen = true;
          tap.onWatermarkReceived(
              Tap.WatermarkLevel.LOW, new WatermarkToken(token), event.sourcePosition());
          return;
        }
        if (window.high().value().equals(token)) {
          if (!lowSeen) {
            throw new WatermarkSequenceException(
                "high watermark arrived before the low watermark for active chunk "
                    + chunk.tableName());
          }
          if (highSeen) {
            throw new WatermarkSequenceException(
                "duplicate high watermark for active chunk " + chunk.tableName());
          }
          highSeen = true;
          tap.onWatermarkReceived(
              Tap.WatermarkLevel.HIGH, new WatermarkToken(token), event.sourcePosition());
          emitRemainingSelectedRows(chunk, remainingSnapshotRows, targetList, event.sourcePosition());
          // Once emitted, the rows are represented in `targetList`, so dropping them here keeps
          // `snapshotRemainingAsMaps` cheap when snapshot() is called on a completed session.
          remainingSnapshotRows.clear();
          return;
        }
        if (currentRunId != null && extractRunId(event) != null) {
          // Stale watermark token carrying some run id — either this runtime's own (same-session
          // retry leftover) or a prior process's orphan that the source log is now replaying
          // (cross-restart). Both are recoverable; drain silently so the new window's tokens can
          // complete. A missing or blank run id falls through to fail closed because that is a
          // writer-contract violation (the metadata table enforces non-blank run_id on write).
          return;
        }
        throw new WatermarkSequenceException(
            "unexpected watermark token '%s' for active chunk %s"
                .formatted(token, chunk.tableName()));
      }

      tap.onCdcEvent(event);

      if (highSeen) {
        targetList.add(event);
        return;
      }

      if (event.tableId().equals(schema.tableId()) && !remainingSnapshotRows.isEmpty()) {
        PrimaryKeyHash key = event.primaryKeyHash();
        if (key == null) {
          key = schema.primaryKeyHashFor(event.primaryKey());
        }
        evictIfPresent(key, event);
        if (event.operationType() == OperationType.UPDATE && !remainingSnapshotRows.isEmpty()) {
          evictAlternateRowKeyIfPresent(event.beforeRow(), event.primaryKey(), key, event);
          evictAlternateRowKeyIfPresent(event.afterRow(), event.primaryKey(), key, event);
        }
      }
      targetList.add(event);
    }

    private void evictIfPresent(PrimaryKeyHash key, ChangeEvent event) {
      if (key == null) {
        return;
      }
      ImmutableRowImage removed = remainingSnapshotRows.remove(key);
      if (removed != null) {
        tap.onChunkCollision(schema, removed, event);
      }
    }

    private void evictAlternateRowKeyIfPresent(
        ImmutableRowImage candidateRow,
        ImmutableRowImage eventPrimaryKey,
        PrimaryKeyHash alreadyEvictedKey,
        ChangeEvent event) {
      if (candidateRow == null) {
        return;
      }
      List<String> pkColumns = schema.primaryKeyColumns();
      boolean allMatchPrimaryKey = true;
      for (int index = 0; index < pkColumns.size(); index++) {
        String pkColumn = pkColumns.get(index);
        Object candidateValue = candidateRow.get(pkColumn);
        if (candidateValue == null) {
          return;
        }
        if (allMatchPrimaryKey && !Objects.equals(candidateValue, eventPrimaryKey.get(pkColumn))) {
          allMatchPrimaryKey = false;
        }
      }
      if (allMatchPrimaryKey) {
        return;
      }
      PrimaryKeyHash candidateKey = schema.primaryKeyHashFor(candidateRow);
      if (candidateKey != null && !candidateKey.equals(alreadyEvictedKey)) {
        evictIfPresent(candidateKey, event);
      }
    }
  }
}
