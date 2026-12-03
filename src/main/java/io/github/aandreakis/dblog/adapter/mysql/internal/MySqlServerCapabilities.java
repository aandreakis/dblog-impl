package io.github.aandreakis.dblog.adapter.mysql.internal;

import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Snapshot of the narrow MySQL server capabilities required by the live adapter. */
public record MySqlServerCapabilities(
    boolean binaryLoggingEnabled,
    String binlogFormat,
    String binlogRowImage,
    boolean gtidEnabled,
    int lowerCaseTableNames,
    String binlogRowMetadata) {
  public MySqlServerCapabilities {
    binlogFormat = normalize(binlogFormat, "binlogFormat");
    binlogRowImage = normalize(binlogRowImage, "binlogRowImage");
    if (lowerCaseTableNames < 0 || lowerCaseTableNames > 2) {
      throw new IllegalArgumentException("lowerCaseTableNames must be in the range 0..2");
    }
    binlogRowMetadata = normalize(binlogRowMetadata, "binlogRowMetadata");
  }

  public void requireStreamingPrerequisites() {
    if (!binaryLoggingEnabled) {
      throw new IllegalStateException(
          "MySQL binary logging must be enabled for the current MySQL adapter slice");
    }
    if (!"ROW".equals(binlogFormat)) {
      throw new IllegalStateException(
          "MySQL binlog_format must be ROW for the current MySQL adapter slice, but was "
              + binlogFormat);
    }
    if (!"FULL".equals(binlogRowImage)) {
      throw new IllegalStateException(
          "MySQL binlog_row_image must be FULL for the current MySQL adapter slice, but was "
              + binlogRowImage);
    }
    if (!"FULL".equals(binlogRowMetadata)) {
      throw new IllegalStateException(
          "MySQL binlog_row_metadata must be FULL for the current MySQL adapter slice"
              + " (needed so TABLE_MAP events carry column names and remain decodable across an"
              + " offline ALTER), but was "
              + binlogRowMetadata);
    }
  }

  /**
   * Refuses to start when global settings make the binlog carry events the log path cannot
   * decode. {@code globalVariables} maps lower-case variable names to values, as read with {@link
   * MySqlSql#logFeatureSettingsSql()}; a missing variable means the server does not have it.
   */
  public void requireSupportedLogFeatures(Map<String, String> globalVariables) {
    Objects.requireNonNull(globalVariables, "globalVariables");
    String compression = globalVariables.get("binlog_transaction_compression");
    if (compression != null
        && ("ON".equalsIgnoreCase(compression.trim()) || "1".equals(compression.trim()))) {
      throw new IllegalStateException(
          "MySQL binlog_transaction_compression must be OFF for the current MySQL adapter slice:"
              + " compressed transactions arrive as TRANSACTION_PAYLOAD events that DBLog does"
              + " not decode. Set binlog_transaction_compression=OFF");
    }
    String rowValueOptions = globalVariables.get("binlog_row_value_options");
    if (rowValueOptions != null
        && rowValueOptions.toUpperCase(Locale.ROOT).contains("PARTIAL_JSON")) {
      throw new IllegalStateException(
          "MySQL binlog_row_value_options must not contain PARTIAL_JSON for the current MySQL"
              + " adapter slice: partial JSON updates arrive as PARTIAL_UPDATE_ROWS_EVENT events"
              + " that DBLog does not decode. Set binlog_row_value_options='', but was "
              + rowValueOptions);
    }
    // Checked in every gtid_mode: the start position takes the server's Executed_Gtid_Set
    // whenever it is non-blank (also under OFF_PERMISSIVE and ON_PERMISSIVE), and the binlog
    // client cannot parse a GTID set that contains a tag.
    for (String variable : new String[] {"gtid_executed", "gtid_purged"}) {
      String gtidSet = globalVariables.get(variable);
      if (containsTaggedGtid(gtidSet)) {
        throw new IllegalStateException(
            "MySQL "
                + variable
                + " contains a tagged GTID (<uuid>:<tag>:<interval>, MySQL 8.4+); tagged GTIDs"
                + " are not supported by the current MySQL adapter slice, which can neither"
                + " decode tagged GTID events nor resume from a GTID set that contains a tag."
                + " "
                + variable
                + "="
                + gtidSet.trim());
      }
    }
  }

  /**
   * Returns whether a GTID set string contains a tag: a {@code :}-separated element after the
   * source UUID that starts with a letter or underscore (intervals start with a digit).
   */
  static boolean containsTaggedGtid(String gtidSet) {
    if (gtidSet == null || gtidSet.isBlank()) {
      return false;
    }
    for (String uuidSet : gtidSet.split(",")) {
      String[] elements = uuidSet.trim().split(":");
      for (int index = 1; index < elements.length; index++) {
        String element = elements[index].trim();
        if (!element.isEmpty()
            && (Character.isLetter(element.charAt(0)) || element.charAt(0) == '_')) {
          return true;
        }
      }
    }
    return false;
  }

  private static String normalize(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value.trim().toUpperCase(Locale.ROOT);
  }
}
