package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.model.WatermarkToken;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.Set;

/**
 * PostgreSQL-only source queries behind the commit-visibility check, kept behind an interface so
 * runtime and factory tests can run on H2 with a fake.
 *
 * <p>Snapshots are returned as the raw text of {@code pg_current_snapshot()::text}; callers parse
 * them with {@link PostgresSnapshot#parse(String)}.
 */
public interface PostgresVisibilityProbe {
  /** {@code SELECT pg_current_snapshot()::text}, run as its own statement on the connection. */
  String currentSnapshot(Connection connection) throws SQLException;

  /**
   * The running transactions that hold a granted lock stronger than {@code ROW SHARE} on a table of
   * the current database, read from {@code pg_locks}: their transaction ids (the low 32 bits) with
   * those tables.
   */
  Map<Long, Set<TableId>> runningWriters(Connection connection) throws SQLException;

  /**
   * Writes a watermark like {@link
   * io.github.aandreakis.dblog.adapter.api.WatermarkMetadataWriter#writeWatermark} (exactly one
   * singleton row) and returns the snapshot of that UPDATE statement ({@code RETURNING
   * pg_current_snapshot()::text}).
   */
  String writeWatermarkReturningSnapshot(Connection connection, String runId, WatermarkToken token)
      throws SQLException;

  /** The server's {@code wal_sender_timeout}; {@link Duration#ZERO} when the timeout is disabled. */
  Duration walSenderTimeout(Connection connection) throws SQLException;

  /** {@code pg_current_wal_insert_lsn()}. */
  PostgresLsn currentWalInsertLsn(Connection connection) throws SQLException;
}
