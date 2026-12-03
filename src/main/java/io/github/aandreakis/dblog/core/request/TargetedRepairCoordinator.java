package io.github.aandreakis.dblog.core.request;

import io.github.aandreakis.dblog.adapter.api.SourceTransaction;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import java.time.Duration;

public interface TargetedRepairCoordinator<TX extends SourceTransaction<?>> {
  TargetedRepairResult<TX> coordinate(DumpRequest request, TableSchema schema);

  default TargetedRepairResult<TX> coordinate(
      DumpRequest request, TableSchema schema, WindowLogConsumer<TX> logConsumer) {
    return coordinate(request, schema);
  }

  void acknowledge(TargetedRepairOutcome<TX> outcome);

  default Duration transactionWaitTimeout() {
    return Duration.ofSeconds(30);
  }
}
