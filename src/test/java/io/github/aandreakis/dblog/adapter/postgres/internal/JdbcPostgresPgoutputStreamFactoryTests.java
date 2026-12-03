package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.runtime.host.RuntimeFailureClassifier;
import io.github.aandreakis.dblog.runtime.host.RuntimeFailureDisposition;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.postgresql.PGConnection;
import org.postgresql.replication.PGReplicationConnection;
import org.postgresql.replication.PGReplicationStream;
import org.postgresql.replication.fluent.ChainedStreamBuilder;
import org.postgresql.replication.fluent.logical.ChainedLogicalStreamBuilder;

class JdbcPostgresPgoutputStreamFactoryTests {
  @Test
  void opensTheStreamWithAutomaticFlushOff() throws Exception {
    Connection replicationConnection = mock(Connection.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    PGConnection pgConnection = mock(PGConnection.class);
    PGReplicationConnection replicationApi = mock(PGReplicationConnection.class);
    ChainedStreamBuilder streamBuilder = mock(ChainedStreamBuilder.class);
    ChainedLogicalStreamBuilder logicalBuilder =
        mock(ChainedLogicalStreamBuilder.class, Answers.RETURNS_SELF);
    PGReplicationStream stream = mock(PGReplicationStream.class);
    when(replicationConnection.getMetaData()).thenReturn(metadata);
    when(metadata.getDatabaseMajorVersion()).thenReturn(18);
    when(replicationConnection.unwrap(PGConnection.class)).thenReturn(pgConnection);
    when(pgConnection.getReplicationAPI()).thenReturn(replicationApi);
    when(replicationApi.replicationStream()).thenReturn(streamBuilder);
    when(streamBuilder.logical()).thenReturn(logicalBuilder);
    when(logicalBuilder.start()).thenReturn(stream);

    PostgresPgoutputStream opened =
        new JdbcPostgresPgoutputStreamFactory()
            .open(
                replicationConnection,
                new PostgresPgoutputStreamRequest("slot", "pub", null, Duration.ofSeconds(10)));

    assertThat(opened).isNotNull();
    verify(logicalBuilder).withAutomaticFlush(false);
    verify(logicalBuilder, never()).withAutomaticFlush(true);
    verify(logicalBuilder).withStatusInterval(10_000, java.util.concurrent.TimeUnit.MILLISECONDS);
    verify(logicalBuilder).withSlotOption("origin", "none");

    opened.forceUpdateStatus();
    verify(stream).forceUpdateStatus();
    verify(stream, never()).setFlushedLSN(org.mockito.ArgumentMatchers.any());
    verify(stream, never()).setAppliedLSN(org.mockito.ArgumentMatchers.any());
  }

  @Test
  void translatesActiveSlotSqlState55006FromStartReplicationIntoRetryableTransientException()
      throws Exception {
    Connection replicationConnection = mock(Connection.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    PGConnection pgConnection = mock(PGConnection.class);
    PGReplicationConnection replicationApi = mock(PGReplicationConnection.class);
    ChainedStreamBuilder streamBuilder = mock(ChainedStreamBuilder.class);
    ChainedLogicalStreamBuilder logicalBuilder =
        mock(ChainedLogicalStreamBuilder.class, Answers.RETURNS_SELF);
    when(replicationConnection.getMetaData()).thenReturn(metadata);
    when(metadata.getDatabaseMajorVersion()).thenReturn(17);
    when(replicationConnection.unwrap(PGConnection.class)).thenReturn(pgConnection);
    when(pgConnection.getReplicationAPI()).thenReturn(replicationApi);
    when(replicationApi.replicationStream()).thenReturn(streamBuilder);
    when(streamBuilder.logical()).thenReturn(logicalBuilder);
    when(logicalBuilder.start())
        .thenThrow(
            new SQLException(
                "ERROR: replication slot \"slot_a\" is active for PID 12345", "55006"));

    Throwable failure =
        catchThrowable(
            () ->
                new JdbcPostgresPgoutputStreamFactory()
                    .open(
                        replicationConnection,
                        new PostgresPgoutputStreamRequest(
                            "slot_a", "pub_a", null, Duration.ofSeconds(10))));

    assertThat(failure)
        .isInstanceOf(SQLTransientConnectionException.class)
        .hasMessageContaining("already active")
        .hasMessageContaining("slot_a");
    assertThat(((SQLException) failure).getSQLState()).isEqualTo("55006");
    assertThat(RuntimeFailureClassifier.classifySource(failure))
        .isEqualTo(RuntimeFailureDisposition.RETRYABLE_AVAILABILITY);

    // Non-55006 contract errors must remain hard contract breaches.
    org.mockito.Mockito.doThrow(
            new SQLException("ERROR: replication slot \"slot_a\" does not exist", "42704"))
        .when(logicalBuilder)
        .start();
    Throwable missingSlotFailure =
        catchThrowable(
            () ->
                new JdbcPostgresPgoutputStreamFactory()
                    .open(
                        replicationConnection,
                        new PostgresPgoutputStreamRequest(
                            "slot_a", "pub_a", null, Duration.ofSeconds(10))));
    assertThat(missingSlotFailure).isNotInstanceOf(SQLTransientConnectionException.class);
    assertThat(RuntimeFailureClassifier.classifySource(missingSlotFailure))
        .isEqualTo(RuntimeFailureDisposition.FAIL_HARD_CONTRACT_BREACH);
  }

  @Test
  void directPgoutputStreamAvoidsSynchronizedMethodsAndSerializesVirtualThreadAccess()
      throws Exception {
    Connection replicationConnection = mock(Connection.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    PGConnection pgConnection = mock(PGConnection.class);
    PGReplicationConnection replicationApi = mock(PGReplicationConnection.class);
    ChainedStreamBuilder streamBuilder = mock(ChainedStreamBuilder.class);
    ChainedLogicalStreamBuilder logicalBuilder =
        mock(ChainedLogicalStreamBuilder.class, Answers.RETURNS_SELF);
    PGReplicationStream delegate = mock(PGReplicationStream.class);
    when(replicationConnection.getMetaData()).thenReturn(metadata);
    when(metadata.getDatabaseMajorVersion()).thenReturn(17);
    when(replicationConnection.unwrap(PGConnection.class)).thenReturn(pgConnection);
    when(pgConnection.getReplicationAPI()).thenReturn(replicationApi);
    when(replicationApi.replicationStream()).thenReturn(streamBuilder);
    when(streamBuilder.logical()).thenReturn(logicalBuilder);
    when(logicalBuilder.start()).thenReturn(delegate);

    PostgresPgoutputStream opened =
        new JdbcPostgresPgoutputStreamFactory()
            .open(
                replicationConnection,
                new PostgresPgoutputStreamRequest("slot", "pub", null, Duration.ofSeconds(10)));

    for (java.lang.reflect.Method method : opened.getClass().getDeclaredMethods()) {
      assertThat(java.lang.reflect.Modifier.isSynchronized(method.getModifiers()))
          .as("method %s must use ReentrantLock instead of synchronized", method.getName())
          .isFalse();
    }

    java.util.concurrent.CountDownLatch insideKeepalive = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch releaseKeepalive = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger concurrentCallers =
        new java.util.concurrent.atomic.AtomicInteger();
    java.util.concurrent.atomic.AtomicBoolean overlapDetected =
        new java.util.concurrent.atomic.AtomicBoolean();
    org.mockito.Mockito.doAnswer(
            invocation -> {
              if (concurrentCallers.incrementAndGet() > 1) {
                overlapDetected.set(true);
              }
              try {
                insideKeepalive.countDown();
                releaseKeepalive.await(2, java.util.concurrent.TimeUnit.SECONDS);
              } finally {
                concurrentCallers.decrementAndGet();
              }
              return null;
            })
        .when(delegate)
        .forceUpdateStatus();
    org.mockito.Mockito.doAnswer(
            invocation -> {
              if (concurrentCallers.incrementAndGet() > 1) {
                overlapDetected.set(true);
              }
              try {
                return null;
              } finally {
                concurrentCallers.decrementAndGet();
              }
            })
        .when(delegate)
        .readPending();

    Thread keepaliveVt =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    opened.forceUpdateStatus();
                  } catch (SQLException ex) {
                    throw new RuntimeException(ex);
                  }
                });
    assertThat(insideKeepalive.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    Thread readerVt =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    opened.readPending();
                  } catch (SQLException ex) {
                    throw new RuntimeException(ex);
                  }
                });
    Thread.sleep(30L);
    assertThat(readerVt.isAlive()).isTrue();
    releaseKeepalive.countDown();
    keepaliveVt.join(2000L);
    readerVt.join(2000L);
    assertThat(keepaliveVt.isAlive()).isFalse();
    assertThat(readerVt.isAlive()).isFalse();
    assertThat(overlapDetected.get()).isFalse();
  }
}
