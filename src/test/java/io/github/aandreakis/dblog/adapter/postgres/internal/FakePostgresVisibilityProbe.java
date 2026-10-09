package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Scripted {@link PostgresVisibilityProbe} for H2-based tests. Snapshot texts are served in call
 * order to both {@link #currentSnapshot} and {@link #writeWatermarkReturningSnapshot}; once the
 * script is exhausted every call returns {@link #idleSnapshot}. Every call is logged.
 */
public final class FakePostgresVisibilityProbe implements PostgresVisibilityProbe {
  private final Deque<String> scriptedSnapshots = new ArrayDeque<>();
  public final List<String> calls = new ArrayList<>();
  public String idleSnapshot = "1000:1000:";
  public Duration walSenderTimeout = Duration.ofSeconds(60);
  public PostgresLsn walInsertLsn = PostgresLsn.parse("FFFFFFFF/0");
  public SQLException snapshotFailure;
  public Runnable onSnapshot = () -> {};
  /** What {@link #runningWriters} returns: transaction id (low 32 bits) to the tables it holds write locks on. */
  public Map<Long, Set<TableId>> writers = new HashMap<>();

  public FakePostgresVisibilityProbe snapshots(String... snapshots) {
    scriptedSnapshots.addAll(List.of(snapshots));
    return this;
  }

  public long count(String call) {
    return calls.stream().filter(entry -> entry.equals(call) || entry.startsWith(call + ":")).count();
  }

  @Override
  public String currentSnapshot(Connection connection) throws SQLException {
    calls.add("snapshot");
    onSnapshot.run();
    if (snapshotFailure != null) {
      throw snapshotFailure;
    }
    return nextSnapshot();
  }

  @Override
  public Map<Long, Set<TableId>> runningWriters(Connection connection) {
    calls.add("writers");
    return writers;
  }

  @Override
  public String writeWatermarkReturningSnapshot(
      Connection connection, String runId, WatermarkToken token) {
    calls.add("watermark-with-snapshot:" + token.value());
    return nextSnapshot();
  }

  @Override
  public Duration walSenderTimeout(Connection connection) {
    calls.add("wal_sender_timeout");
    return walSenderTimeout;
  }

  @Override
  public PostgresLsn currentWalInsertLsn(Connection connection) {
    calls.add("wal_insert_lsn");
    return walInsertLsn;
  }

  private String nextSnapshot() {
    String scripted = scriptedSnapshots.pollFirst();
    return scripted == null ? idleSnapshot : scripted;
  }
}
