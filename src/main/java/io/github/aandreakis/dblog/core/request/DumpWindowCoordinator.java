package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import java.time.Duration;
import java.util.Optional;

public interface DumpWindowCoordinator<TX extends SourceTransaction<?>> {
  Optional<DumpWindowOutcome<TX>> coordinateNextTableChunk(
      String jobId, TableSchema schema, int chunkSize);

  default Optional<DumpWindowOutcome<TX>> coordinateNextTableChunk(
      String jobId, TableSchema schema, int chunkSize, WindowLogConsumer<TX> logConsumer) {
    return coordinateNextTableChunk(jobId, schema, chunkSize);
  }

  boolean hasRemainingTableWork(String jobId, TableSchema schema, int chunkSize);

  void acknowledgeCompletedBatch(DumpWindowOutcome<TX> outcome);

  default void abortActiveChunk(String jobId, TableSchema schema) {}

  default Duration transactionWaitTimeout() {
    return Duration.ofSeconds(30);
  }
}
