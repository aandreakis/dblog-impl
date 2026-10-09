package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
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
  }
}
