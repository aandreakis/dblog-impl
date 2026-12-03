package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.adapter.api.HeartbeatMetadataWriter;
import io.github.aandreakis.dblog.adapter.api.OpenedSourceRuntime;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.SourceChunkReader;
import io.github.aandreakis.dblog.adapter.api.WatermarkMetadataWriter;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLiveStreamingRuntime;
import io.github.aandreakis.dblog.adapter.postgres.PostgresLsn;
import io.github.aandreakis.dblog.adapter.postgres.PostgresPgoutputTransaction;
import io.github.aandreakis.dblog.adapter.postgres.PostgresSourceCheckpointStore;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.tap.Tap;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Builds the first real stream-fed PostgreSQL runtime path. */
public final class PostgresLiveRuntimeFactory {
  private static final Logger log = LoggerFactory.getLogger(PostgresLiveRuntimeFactory.class);

  private final PostgresPgoutputStreamFactory streamFactory;
  private final PostgresReplicationResourcesPreflight replicationResourcesPreflight;
  private final JdbcPostgresReplicaIdentityInspector replicaIdentityInspector;
  private final PostgresReplicaIdentityPolicy replicaIdentityPolicy;
  private final PostgresVisibilityProbe visibilityProbe;

  public PostgresLiveRuntimeFactory() {
    this(new JdbcPostgresPgoutputStreamFactory(), new PostgresReplicationResourcesPreflight());
  }

  public PostgresLiveRuntimeFactory(
      PostgresPgoutputStreamFactory streamFactory,
      PostgresReplicationResourcesPreflight replicationResourcesPreflight) {
    this(
        streamFactory,
        replicationResourcesPreflight,
        new JdbcPostgresReplicaIdentityInspector(),
        new PostgresReplicaIdentityPolicy());
  }

  public PostgresLiveRuntimeFactory(
      PostgresPgoutputStreamFactory streamFactory,
      PostgresReplicationResourcesPreflight replicationResourcesPreflight,
      JdbcPostgresReplicaIdentityInspector replicaIdentityInspector,
      PostgresReplicaIdentityPolicy replicaIdentityPolicy) {
    this(
        streamFactory,
        replicationResourcesPreflight,
        replicaIdentityInspector,
        replicaIdentityPolicy,
        new JdbcPostgresVisibilityProbe());
  }

  public PostgresLiveRuntimeFactory(
      PostgresPgoutputStreamFactory streamFactory,
      PostgresReplicationResourcesPreflight replicationResourcesPreflight,
      JdbcPostgresReplicaIdentityInspector replicaIdentityInspector,
      PostgresReplicaIdentityPolicy replicaIdentityPolicy,
      PostgresVisibilityProbe visibilityProbe) {
    this.streamFactory = Objects.requireNonNull(streamFactory, "streamFactory");
    this.replicationResourcesPreflight =
        Objects.requireNonNull(replicationResourcesPreflight, "replicationResourcesPreflight");
    this.replicaIdentityInspector =
        Objects.requireNonNull(replicaIdentityInspector, "replicaIdentityInspector");
    this.replicaIdentityPolicy =
        Objects.requireNonNull(replicaIdentityPolicy, "replicaIdentityPolicy");
    this.visibilityProbe = Objects.requireNonNull(visibilityProbe, "visibilityProbe");
  }

  /**
   * Open the live pgoutput runtime using a pre-opened pair of connections. Ownership of both
   * connections transfers to the returned runtime on success; on failure neither connection is
   * closed here — the caller still owns them and must close via {@link
   * io.github.aandreakis.dblog.adapter.api.SourceConnections#close()}.
   */
  public OpenedSourceRuntime<PostgresPgoutputTransaction> open(
      RelationalSourceConfig config,
      Connection sqlConnection,
      Connection replicationConnection,
      List<TableSchema> contractSchemas,
      SourceChunkReader chunkReader,
      WatermarkMetadataWriter watermarkWriter,
      HeartbeatMetadataWriter heartbeatWriter,
      PostgresSourceCheckpointStore checkpointStore,
      Tap tap)
      throws Exception {
    Objects.requireNonNull(config, "config");
    Objects.requireNonNull(sqlConnection, "sqlConnection");
    Objects.requireNonNull(replicationConnection, "replicationConnection");
    Objects.requireNonNull(contractSchemas, "contractSchemas");
    Objects.requireNonNull(chunkReader, "chunkReader");
    Objects.requireNonNull(watermarkWriter, "watermarkWriter");
    Objects.requireNonNull(heartbeatWriter, "heartbeatWriter");
    Objects.requireNonNull(checkpointStore, "checkpointStore");
    Objects.requireNonNull(tap, "tap");
    PostgresPrimaryKeyPolicy.requireSupportedForCapture(contractSchemas);

    PostgresReplicationResourcesRequest resourcesRequest =
        PostgresReplicationResourcesRequestFactory.build(config, contractSchemas);
    String databaseName = resourcesRequest.databaseName();
    String publicationName = resourcesRequest.publication().publicationName();
    String slotName = resourcesRequest.slot().slotName();
    Duration statusInterval =
        durationOption(config.options(), "postgres.statusInterval", Duration.ofSeconds(10));

    // PostgreSQL does not need a separate bootstrap-resume position: if the slot was created
    // successfully, its own restart_lsn is the durable first-run position. Contrast MySQL, where
    // the binlog has no equivalent property and the adapter therefore persists an explicit
    // bootstrap resume.
    PostgresLsn loadedCheckpoint = checkpointStore.load(config.sourceId()).orElse(null);
    PostgresLsn startLsn = loadedCheckpoint;

    // Startup preflight: all captured tables must be leaf tables and use REPLICA IDENTITY FULL
    // before we commit to opening the replication slot. Deferring this to the first RELATION
    // message on the stream would leak partial events; this gate intentionally runs up front.
    for (TableSchema schema : contractSchemas) {
      TableId tableId = schema.tableId();
      PostgresReplicaIdentityState state =
          replicaIdentityInspector
              .readReplicaIdentity(sqlConnection, tableId)
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "captured PostgreSQL table is missing or inaccessible at replica-identity"
                              + " preflight: "
                              + tableId.displayName()));
      replicaIdentityPolicy.requireLeafTable(state);
      replicaIdentityPolicy.requireReplicaIdentityFull(state);
    }

    watermarkWriter.ensureMetadataTable(sqlConnection);
    heartbeatWriter.ensureHeartbeatTable(sqlConnection);
    PostgresReplicationResourcesResult replicationResources =
        replicationResourcesPreflight.inspectAndEnsure(sqlConnection, resourcesRequest);
    validateStartLsnAvailability(loadedCheckpoint, replicationResources.slot(), config.sourceId(), checkpointStore);
    if (loadedCheckpoint != null) {
      validateStartLsnAgainstServer(
          loadedCheckpoint,
          replicationResources.slot(),
          visibilityProbe.currentWalInsertLsn(sqlConnection),
          config.sourceId(),
          checkpointStore);
    }

    PostgresPgoutputStream stream =
        streamFactory.open(
            replicationConnection,
            new PostgresPgoutputStreamRequest(
                slotName, publicationName, startLsn, statusInterval));
    try {
      String runId = UUID.randomUUID().toString();
      String sourceStreamId = slotName;
      PostgresTransactionStreamingSession session =
          new PostgresTransactionStreamingSession(
              databaseName,
              runId,
              sourceStreamId,
              config.sourceId(),
              contractSchemas,
              stream,
              checkpointStore);
      return new OpenedSourceRuntime<>(
          new PostgresLiveStreamingRuntime(
              runId,
              sqlConnection,
              replicationConnection,
              config.sourceId(),
              sourceStreamId,
              checkpointStore,
              watermarkWriter,
              heartbeatWriter,
              session,
              new PostgresVisibilityGuard(visibilityProbe, statusInterval),
              tap,
              keepaliveIntervalFor(statusInterval)),
          chunkReader,
          loadedCheckpoint == null ? null : loadedCheckpoint.displayValue());
    } catch (Throwable failure) {
      try {
        stream.close();
      } catch (Exception closeFailure) {
        failure.addSuppressed(closeFailure);
      }
      throw failure;
    }
  }

  private static Duration durationOption(
      Map<String, String> options, String key, Duration defaultValue) {
    String raw = options.get(key);
    if (raw == null || raw.isBlank()) {
      return defaultValue;
    }
    return Duration.parse(raw.trim());
  }

  private static Duration keepaliveIntervalFor(Duration statusInterval) {
    if (statusInterval.isZero() || statusInterval.isNegative()) {
      return Duration.ZERO;
    }
    Duration half = statusInterval.dividedBy(2);
    Duration capped = half.compareTo(Duration.ofSeconds(5)) > 0 ? Duration.ofSeconds(5) : half;
    return capped.compareTo(Duration.ofMillis(100)) < 0 ? Duration.ofMillis(100) : capped;
  }

  private static void validateStartLsnAvailability(
      PostgresLsn loadedCheckpoint,
      PostgresReplicationSlotState slotState,
      String sourceId,
      PostgresSourceCheckpointStore checkpointStore) {
    if (loadedCheckpoint == null || slotState.restartLsn().isEmpty()) {
      return;
    }
    if (loadedCheckpoint.compareTo(slotState.restartLsn().orElseThrow()) >= 0) {
      return;
    }
    String reason =
        "PostgreSQL logical slot no longer retains required checkpoint LSN "
            + loadedCheckpoint.displayValue()
            + "; full dump required because data loss was detected";
    checkpointStore.saveFullDumpRequiredSignal(sourceId, null, reason);
    throw new IllegalStateException(reason);
  }

  /**
   * Open-time checks of the local checkpoint against the server (commit-visibility premise 2: the
   * stream's start point is not ahead of the server's WAL).
   *
   * <ul>
   *   <li>A slot {@code confirmed_flush_lsn} above the local checkpoint is logged: the server then
   *       starts streaming at its confirmed position, skipping transactions DBLog never
   *       acknowledged. Possible only after an automatic flush (disabled by this adapter) or an
   *       external slot advance.
   *   <li>A local checkpoint above {@code pg_current_wal_insert_lsn()} fails closed with a
   *       full-dump-required signal: the server lost WAL that DBLog already consumed, for example
   *       after a failover to a standby that was behind.
   * </ul>
   */
  private static void validateStartLsnAgainstServer(
      PostgresLsn loadedCheckpoint,
      PostgresReplicationSlotState slotState,
      PostgresLsn serverWalInsertLsn,
      String sourceId,
      PostgresSourceCheckpointStore checkpointStore) {
    slotState
        .confirmedFlushLsn()
        .filter(confirmedFlush -> confirmedFlush.compareTo(loadedCheckpoint) > 0)
        .ifPresent(
            confirmedFlush ->
                log.warn(
                    "PostgreSQL logical slot {} confirmed_flush_lsn {} is above the local checkpoint"
                        + " {}; the server streams from its confirmed position, so transactions in"
                        + " between were confirmed without DBLog acknowledging them (automatic"
                        + " flush or an external slot advance)",
                    slotState.slotName(),
                    confirmedFlush.displayValue(),
                    loadedCheckpoint.displayValue()));
    if (loadedCheckpoint.compareTo(serverWalInsertLsn) <= 0) {
      return;
    }
    String reason =
        "PostgreSQL local checkpoint LSN "
            + loadedCheckpoint.displayValue()
            + " is ahead of the server's current WAL insert position "
            + serverWalInsertLsn.displayValue()
            + "; the server lost WAL that DBLog already consumed (for example after a failover to"
            + " a standby that was behind); full dump required because data loss was detected";
    checkpointStore.saveFullDumpRequiredSignal(sourceId, null, reason);
    throw new IllegalStateException(reason);
  }
}
