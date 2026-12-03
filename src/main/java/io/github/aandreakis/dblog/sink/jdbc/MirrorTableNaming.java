package io.github.aandreakis.dblog.sink.jdbc;

import io.github.aandreakis.dblog.core.model.TableId;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;

/**
 * Single source of truth for the typed JDBC sink's mirror-table naming. Used by both
 * {@link JdbcTypedChangeEventSink} (to create and address the mirror table) and the version-matrix
 * test reader (to address it for inspection assertions). Centralising the algorithm prevents the
 * test from silently drifting out of sync with the production sanitisation rule.
 *
 * <p>Mirror table names are deterministic, collision-free, and strictly bounded to
 * {@link #MAX_MIRROR_TABLE_NAME_LENGTH} total characters (including the {@code MIRROR_} prefix and
 * hash suffix): {@code MIRROR_<sanitized_stem>_<12_hex_sha256>}. The hash is computed over the
 * length-prefixed {@code (databaseName, schemaName, tableName)} tuple so case variants
 * ({@code Users} vs {@code users}), separator ambiguities ({@code a_b.c} vs {@code a.b_c}),
 * punctuation folding ({@code a-b} vs {@code a_b}), and long truncated prefixes never collide.
 */
public final class MirrorTableNaming {

  /**
   * Maximum total length of a generated mirror table identifier (including the {@code MIRROR_}
   * prefix and hash suffix). Keeps mirror names strictly under PostgreSQL's 63-char
   * {@code NAMEDATALEN} limit and H2's 256-char identifier limit.
   */
  public static final int MAX_MIRROR_TABLE_NAME_LENGTH = 60;

  private static final String PREFIX = "MIRROR_";
  private static final int HASH_HEX_LENGTH = 12;
  private static final int MAX_STEM_LENGTH =
      MAX_MIRROR_TABLE_NAME_LENGTH - PREFIX.length() - 1 - HASH_HEX_LENGTH;

  private MirrorTableNaming() {}

  /** Derives the mirror table name for {@code tableId}. See class javadoc for the algorithm. */
  public static String deriveMirrorTableName(TableId tableId) {
    Objects.requireNonNull(tableId, "tableId");
    String raw =
        (tableId.databaseName() == null ? "" : tableId.databaseName())
            + "_"
            + (tableId.schemaName() == null ? "" : tableId.schemaName())
            + "_"
            + tableId.tableName();
    String stem =
        raw.replaceAll("[^A-Za-z0-9_]", "_")
            .replaceAll("_+", "_")
            .replaceAll("^_+|_+$", "")
            .toUpperCase(Locale.ROOT);
    if (stem.length() > MAX_STEM_LENGTH) {
      stem = stem.substring(0, MAX_STEM_LENGTH).replaceAll("_+$", "");
    }
    String suffix = tableIdentityHash(tableId);
    if (stem.isEmpty()) {
      return PREFIX + suffix;
    }
    return PREFIX + stem + "_" + suffix;
  }

  private static String tableIdentityHash(TableId tableId) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      updateComponent(digest, tableId.databaseName());
      updateComponent(digest, tableId.schemaName());
      updateComponent(digest, tableId.tableName());
      byte[] hash = digest.digest();
      return HexFormat.of().withUpperCase().formatHex(hash, 0, HASH_HEX_LENGTH / 2);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 should always exist", e);
    }
  }

  private static void updateComponent(MessageDigest digest, String value) {
    if (value == null) {
      digest.update("-1:".getBytes(StandardCharsets.UTF_8));
      return;
    }
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    digest.update((bytes.length + ":").getBytes(StandardCharsets.UTF_8));
    digest.update(bytes);
    digest.update((byte) '|');
  }
}
