package io.github.aandreakis.dblog.adapter.postgres.internal;

import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfig;
import io.github.aandreakis.dblog.adapter.api.RelationalSourceConfigValidator;
import io.github.aandreakis.dblog.adapter.postgres.PostgresDialect;
import io.github.aandreakis.dblog.config.PostgresResourceOwnership;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.reconcile.HeartbeatMetadata;
import io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Derives a {@link PostgresReplicationResourcesRequest} from a {@link RelationalSourceConfig}
 * and the captured contract schemas. Shared between {@link PostgresLiveRuntimeFactory} and
 * {@link PostgresSourcePreflight} so option parsing and publication-table derivation exist in
 * exactly one place.
 */
final class PostgresReplicationResourcesRequestFactory {
  static final int POSTGRES_IDENTIFIER_MAX_LENGTH = 63;
  private static final int TRUNCATION_HASH_HEX_LENGTH = 10;

  private PostgresReplicationResourcesRequestFactory() {}

  static PostgresReplicationResourcesRequest build(
      RelationalSourceConfig config, List<TableSchema> contractSchemas) {
    Objects.requireNonNull(config, "config");
    Objects.requireNonNull(contractSchemas, "contractSchemas");

    String databaseName =
        config.databaseName() == null
            ? RelationalSourceConfigValidator.databaseNameFromJdbcUrl(
                config.jdbcUrl(), PostgresDialect.JDBC_PREFIX, PostgresDialect.DISPLAY_NAME)
            : config.databaseName();
    String publicationName =
        stringOption(
            config.options(),
            "postgres.publicationName",
            derivePrefixedIdentifier("pub_", config.sourceId()));
    String slotName =
        stringOption(
            config.options(),
            "postgres.slotName",
            derivePrefixedIdentifier("slot_", config.sourceId()));
    PostgresResourceOwnership publicationOwnership =
        ownershipOption(
            config.options(),
            "postgres.publicationOwnership",
            PostgresResourceOwnership.DBLOG_MANAGED);
    PostgresResourceOwnership slotOwnership =
        ownershipOption(
            config.options(), "postgres.slotOwnership", PostgresResourceOwnership.DBLOG_MANAGED);
    boolean slotFailover = booleanOption(config.options(), "postgres.slotFailover", false);

    return new PostgresReplicationResourcesRequest(
        databaseName,
        new PostgresPublicationConfig(
            databaseName,
            publicationName,
            publicationTables(databaseName, contractSchemas),
            publicationOwnership),
        new PostgresReplicationSlotConfig(
            slotName, databaseName, "pgoutput", false, false, slotFailover, slotOwnership));
  }

  static String stringOption(Map<String, String> options, String key, String defaultValue) {
    String raw = options.get(key);
    if (raw == null || raw.isBlank()) {
      return defaultValue;
    }
    return raw.trim();
  }

  static boolean booleanOption(Map<String, String> options, String key, boolean defaultValue) {
    String raw = options.get(key);
    if (raw == null || raw.isBlank()) {
      return defaultValue;
    }
    return Boolean.parseBoolean(raw.trim());
  }

  static PostgresResourceOwnership ownershipOption(
      Map<String, String> options, String key, PostgresResourceOwnership defaultValue) {
    String raw = options.get(key);
    if (raw == null || raw.isBlank()) {
      return defaultValue;
    }
    return PostgresResourceOwnership.valueOf(raw.trim().toUpperCase(Locale.ROOT));
  }

  private static List<TableId> publicationTables(
      String databaseName, List<TableSchema> contractSchemas) {
    LinkedHashSet<TableId> tables = new LinkedHashSet<>();
    for (TableSchema schema : contractSchemas) {
      tables.add(schema.tableId());
    }
    tables.add(WatermarkMetadata.tableIdFor(databaseName));
    tables.add(HeartbeatMetadata.tableIdFor(databaseName));
    return List.copyOf(new ArrayList<>(tables));
  }

  /**
   * Builds a PostgreSQL identifier with {@code prefix} that stays within the 63-byte
   * {@code NAMEDATALEN - 1} limit. Short clean ASCII identifiers preserve {@code prefix + sanitized}.
   * Identifiers that contain characters outside {@code [A-Za-z0-9_]} or exceed 63 bytes append a
   * deterministic SHA-256 suffix derived from the original trimmed source identifier so distinct
   * names do not collide.
   */
  static String derivePrefixedIdentifier(String prefix, String value) {
    Objects.requireNonNull(prefix, "prefix");
    Objects.requireNonNull(value, "value");
    if (value.isBlank()) {
      throw new IllegalArgumentException("value must not be blank");
    }
    String trimmed = value.trim();
    boolean hasNonIdentifierChars = !trimmed.matches("[A-Za-z0-9_]+");
    String sanitized = trimmed.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
    if (sanitized.isBlank()) {
      sanitized = "runtime";
    }
    if (!hasNonIdentifierChars
        && prefix.length() + sanitized.length() <= POSTGRES_IDENTIFIER_MAX_LENGTH) {
      return prefix + sanitized;
    }
    String hashSuffix = shortSha256Hex(trimmed);
    int maxBaseLength =
        POSTGRES_IDENTIFIER_MAX_LENGTH - prefix.length() - 1 - hashSuffix.length();
    if (maxBaseLength <= 0) {
      throw new IllegalArgumentException("prefix is too long for PostgreSQL identifier limit");
    }
    String base =
        sanitized.length() > maxBaseLength ? sanitized.substring(0, maxBaseLength) : sanitized;
    return prefix + base + "_" + hashSuffix;
  }

  private static String shortSha256Hex(String value) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(hash, 0, TRUNCATION_HASH_HEX_LENGTH / 2);
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 digest algorithm is unavailable", ex);
    }
  }
}
