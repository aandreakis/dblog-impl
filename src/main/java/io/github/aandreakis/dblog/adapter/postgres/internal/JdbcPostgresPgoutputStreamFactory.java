package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.postgresql.replication.fluent.logical.ChainedLogicalStreamBuilder;

/**
 * Opens a live PostgreSQL {@code pgoutput} stream through pgJDBC using its public replication
 * API. This matches Debezium's {@code PostgresReplicationConnection} pattern and requires
 * {@code org.postgresql:postgresql} to be on the compile classpath (declared as
 * {@code implementation} in {@code build.gradle}).
 */
public final class JdbcPostgresPgoutputStreamFactory implements PostgresPgoutputStreamFactory {
  @Override
  public PostgresPgoutputStream open(
      Connection replicationConnection, PostgresPgoutputStreamRequest request) throws SQLException {
    Objects.requireNonNull(replicationConnection, "replicationConnection");
    Objects.requireNonNull(request, "request");
    PostgresServerVersion serverVersion = PostgresServerVersion.from(replicationConnection);

    PGConnection pgConnection = replicationConnection.unwrap(PGConnection.class);
    ChainedLogicalStreamBuilder builder =
        pgConnection
            .getReplicationAPI()
            .replicationStream()
            .logical()
            .withSlotName(request.slotName())
            .withSlotOption("proto_version", "1")
            .withSlotOption("publication_names", request.publicationName())
            .withSlotOption("binary", false)
            .withSlotOption("messages", false);
    if (serverVersion.supportsPgoutputOriginOption()) {
      builder = builder.withSlotOption("origin", "none");
    }
    // Automatic flush off: with it on, pgJDBC raises the flush position on a keepalive to the
    // server's send position when its last reported flush is at or above the start of the last
    // received message, so the server could confirm transactions DBLog has received but not yet
    // acknowledged (for example ones buffered in an open window). The flush position now moves
    // only through acknowledge().
    builder =
        builder
            .withStatusInterval(
                Math.toIntExact(request.statusInterval().toMillis()), TimeUnit.MILLISECONDS)
            .withAutomaticFlush(false);
    if (request.startLsn() != null) {
      builder = builder.withStartPosition(LogSequenceNumber.valueOf(request.startLsn().asLong()));
    }
    try {
      return new DirectPostgresPgoutputStream(builder.start());
    } catch (SQLException ex) {
      if (isActiveSlotConflict(ex)) {
        throw new SQLTransientConnectionException(
            "PostgreSQL logical slot is already active and temporarily unavailable: "
                + request.slotName(),
            "55006",
            ex);
      }
      throw ex;
    }
  }

  private static boolean isActiveSlotConflict(SQLException ex) {
    SQLException current = ex;
    while (current != null) {
      if ("55006".equals(current.getSQLState())) {
        return true;
      }
      String message = current.getMessage();
      if (message != null) {
        String lower = message.toLowerCase(Locale.ROOT);
        if (lower.contains("replication slot") && lower.contains("active")) {
          return true;
        }
      }
      current = current.getNextException();
    }
    return false;
  }

  /**
   * Direct pgJDBC-backed implementation of {@link PostgresPgoutputStream}. Uses a
   * {@link ReentrantLock} so virtual-thread keepalive status updates do not pin carrier threads.
   */
  private static final class DirectPostgresPgoutputStream implements PostgresPgoutputStream {
    private final PGReplicationStream delegate;
    private final ReentrantLock lock = new ReentrantLock();

    private DirectPostgresPgoutputStream(PGReplicationStream delegate) {
      this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public Optional<ByteBuffer> readPending() throws SQLException {
      lock.lock();
      try {
        ByteBuffer buffer = delegate.readPending();
        return buffer == null ? Optional.empty() : Optional.of(buffer.asReadOnlyBuffer());
      } finally {
        lock.unlock();
      }
    }

    @Override
    public Optional<PostgresLsn> lastReceiveLsn() throws SQLException {
      lock.lock();
      try {
        LogSequenceNumber lsn = delegate.getLastReceiveLSN();
        if (lsn == null || lsn.asLong() == 0L) {
          return Optional.empty();
        }
        return Optional.of(PostgresLsn.fromLong(lsn.asLong()));
      } finally {
        lock.unlock();
      }
    }

    @Override
    public void setAppliedLsn(PostgresLsn lsn) throws SQLException {
      Objects.requireNonNull(lsn, "lsn");
      lock.lock();
      try {
        delegate.setAppliedLSN(LogSequenceNumber.valueOf(lsn.asLong()));
      } finally {
        lock.unlock();
      }
    }

    @Override
    public void setFlushedLsn(PostgresLsn lsn) throws SQLException {
      Objects.requireNonNull(lsn, "lsn");
      lock.lock();
      try {
        delegate.setFlushedLSN(LogSequenceNumber.valueOf(lsn.asLong()));
      } finally {
        lock.unlock();
      }
    }

    @Override
    public void forceUpdateStatus() throws SQLException {
      lock.lock();
      try {
        delegate.forceUpdateStatus();
      } finally {
        lock.unlock();
      }
    }

    @Override
    public void close() throws SQLException {
      lock.lock();
      try {
        delegate.close();
      } finally {
        lock.unlock();
      }
    }
  }
}
