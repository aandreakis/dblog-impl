package io.github.aandreakis.dblog.adapter.mysql;

import io.github.aandreakis.dblog.core.model.SourcePosition;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Typed durable MySQL binlog position for the MySQL adapter.
 *
 * <p>The position contract records a binlog file and byte position, with an optional GTID set.
 */
public record MySqlSourcePosition(String binlogFilename, long binlogPosition, String gtidSet)
    implements SourcePosition, Comparable<MySqlSourcePosition> {
  private static final String GTID_PREFIX = ";gtid=";

  public MySqlSourcePosition {
    binlogFilename = requireNonBlank(binlogFilename, "binlogFilename");
    if (binlogPosition < 0) {
      throw new IllegalArgumentException("binlogPosition must be >= 0");
    }
    gtidSet = normalizeOptional(gtidSet);
  }

  public static MySqlSourcePosition parse(String value) {
    Objects.requireNonNull(value, "value");
    if (value.isBlank()) {
      throw new IllegalArgumentException("MySQL source position must not be blank");
    }
    String fileAndPosition = value;
    String gtidSet = null;
    int gtidIndex = value.indexOf(GTID_PREFIX);
    if (gtidIndex >= 0) {
      fileAndPosition = value.substring(0, gtidIndex);
      gtidSet = value.substring(gtidIndex + GTID_PREFIX.length());
      if (gtidSet.isBlank()) {
        throw new IllegalArgumentException(
            "MySQL source position gtidSet must not be blank when present");
      }
    }
    int separator = fileAndPosition.lastIndexOf(':');
    if (separator <= 0 || separator == fileAndPosition.length() - 1) {
      throw new IllegalArgumentException(
          "MySQL source position must use the form <binlogFilename>:<binlogPosition>[;gtid=<set>], but was: "
              + value);
    }
    String filename = fileAndPosition.substring(0, separator);
    long position;
    try {
      position = Long.parseLong(fileAndPosition.substring(separator + 1));
    } catch (NumberFormatException ex) {
      throw new IllegalArgumentException(
          "MySQL source position binlogPosition must be a base-10 integer: " + value, ex);
    }
    return new MySqlSourcePosition(filename, position, gtidSet);
  }

  @Override
  public String displayValue() {
    String value = binlogFilename + ":" + binlogPosition;
    return gtidSet == null ? value : value + GTID_PREFIX + gtidSet;
  }

  /**
   * Compares two MySQL binlog positions.
   *
   * <p>When both positions carry a GTID set, ordering uses GTID set inclusion so checkpoint
   * advancement survives replica failover even when {@code log_bin_basename} prefixes or file
   * sequence numbers change. Divergent GTID histories fail closed with {@link
   * IllegalStateException}. When both GTID sets are equal, matching filename prefixes break ties
   * numerically by binlog sequence and byte offset.
   *
   * <p>When both positions lack a GTID set, comparison falls back to numeric binlog sequence and
   * byte offset within the same filename prefix. Comparing a GTID position with a non-GTID position
   * fails closed with {@link IllegalStateException} to preserve a strict transitive order.
   */
  @Override
  public int compareTo(MySqlSourcePosition other) {
    Objects.requireNonNull(other, "other");
    if ((gtidSet == null) != (other.gtidSet == null)) {
      throw new IllegalStateException(
          "Cannot compare a MySQL GTID position with a non-GTID position: "
              + displayValue()
              + " vs "
              + other.displayValue());
    }
    if (gtidSet != null && other.gtidSet != null) {
      ParsedGtidSet thisGtid = ParsedGtidSet.parse(gtidSet);
      ParsedGtidSet otherGtid = ParsedGtidSet.parse(other.gtidSet);
      boolean thisSubsetOfOther = thisGtid.isSubsetOf(otherGtid);
      boolean otherSubsetOfThis = otherGtid.isSubsetOf(thisGtid);
      if (thisSubsetOfOther && otherSubsetOfThis) {
        ParsedBinlogFilename thisParsed = ParsedBinlogFilename.parse(binlogFilename);
        ParsedBinlogFilename otherParsed = ParsedBinlogFilename.parse(other.binlogFilename);
        int prefixComparison = thisParsed.prefix().compareTo(otherParsed.prefix());
        if (prefixComparison != 0) {
          return prefixComparison;
        }
        return compareFileAndPosition(thisParsed, binlogPosition, otherParsed, other.binlogPosition);
      }
      if (otherSubsetOfThis) {
        return 1;
      }
      if (thisSubsetOfOther) {
        return -1;
      }
      throw new IllegalStateException(
          "MySQL GTID sets are divergent and not comparable: "
              + gtidSet
              + " vs "
              + other.gtidSet);
    }
    ParsedBinlogFilename thisParsed = ParsedBinlogFilename.parse(binlogFilename);
    ParsedBinlogFilename otherParsed = ParsedBinlogFilename.parse(other.binlogFilename);
    if (!thisParsed.prefix().equals(otherParsed.prefix())) {
      throw new IllegalStateException(
          "MySQL binlog positions have different filename prefixes and are not comparable: "
              + binlogFilename
              + " vs "
              + other.binlogFilename);
    }
    return compareFileAndPosition(thisParsed, binlogPosition, otherParsed, other.binlogPosition);
  }

  private static int compareFileAndPosition(
      ParsedBinlogFilename leftFile,
      long leftPosition,
      ParsedBinlogFilename rightFile,
      long rightPosition) {
    int sequenceComparison = Long.compareUnsigned(leftFile.sequence(), rightFile.sequence());
    if (sequenceComparison != 0) {
      return sequenceComparison;
    }
    return Long.compareUnsigned(leftPosition, rightPosition);
  }

  private record GtidInterval(long start, long end) {}

  private static final class ParsedGtidSet {
    private static final Pattern VALID_GTID_TAG = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]{0,31}$");

    private final Map<String, List<GtidInterval>> intervalsByScope;

    private ParsedGtidSet(Map<String, List<GtidInterval>> intervalsByScope) {
      this.intervalsByScope = intervalsByScope;
    }

    private static ParsedGtidSet parse(String rawGtidSet) {
      Map<String, List<GtidInterval>> rawIntervals = new HashMap<>();
      String[] entries = rawGtidSet.split(",", -1);
      for (String rawEntry : entries) {
        String entry = rawEntry.trim();
        if (entry.isEmpty()) {
          throw new IllegalStateException("Malformed MySQL GTID set: empty entry in " + rawGtidSet);
        }
        String[] parts = entry.split(":", -1);
        if (parts.length < 2 || parts[0].isBlank()) {
          throw new IllegalStateException("Malformed MySQL GTID set entry: " + entry);
        }
        String sourceId = parts[0].trim().toLowerCase(Locale.ROOT);
        String currentScope = sourceId;
        boolean parsedAnyInterval = false;
        boolean expectingIntervalForTag = false;
        for (int index = 1; index < parts.length; index++) {
          String token = parts[index].trim();
          if (token.isEmpty()) {
            throw new IllegalStateException("Malformed MySQL GTID set entry: " + entry);
          }
          if (!Character.isDigit(token.charAt(0))) {
            if (expectingIntervalForTag || !VALID_GTID_TAG.matcher(token).matches()) {
              throw new IllegalStateException("Malformed MySQL GTID set entry: " + entry);
            }
            // MySQL 8.4 tagged GTID segment: <uuid>:<tag>:<interval>[:<interval>...]
            currentScope = sourceId + ":" + token.toLowerCase(Locale.ROOT);
            expectingIntervalForTag = true;
            continue;
          }
          GtidInterval interval = parseInterval(token, entry);
          rawIntervals.computeIfAbsent(currentScope, ignored -> new ArrayList<>()).add(interval);
          parsedAnyInterval = true;
          expectingIntervalForTag = false;
        }
        if (!parsedAnyInterval || expectingIntervalForTag) {
          throw new IllegalStateException("Malformed MySQL GTID set entry: " + entry);
        }
      }
      if (rawIntervals.isEmpty()) {
        throw new IllegalStateException("Malformed MySQL GTID set: " + rawGtidSet);
      }
      Map<String, List<GtidInterval>> merged = new HashMap<>();
      for (Map.Entry<String, List<GtidInterval>> entry : rawIntervals.entrySet()) {
        merged.put(entry.getKey(), mergeIntervals(entry.getValue()));
      }
      return new ParsedGtidSet(merged);
    }

    private static GtidInterval parseInterval(String token, String fullEntry) {
      int dash = token.indexOf('-');
      try {
        if (dash < 0) {
          long value = Long.parseLong(token);
          if (value <= 0L) {
            throw new IllegalStateException("Malformed MySQL GTID interval: " + fullEntry);
          }
          return new GtidInterval(value, value);
        }
        if (dash == 0 || dash == token.length() - 1 || token.indexOf('-', dash + 1) >= 0) {
          throw new IllegalStateException("Malformed MySQL GTID interval: " + fullEntry);
        }
        long start = Long.parseLong(token.substring(0, dash));
        long end = Long.parseLong(token.substring(dash + 1));
        if (start <= 0L || end < start) {
          throw new IllegalStateException("Malformed MySQL GTID interval: " + fullEntry);
        }
        return new GtidInterval(start, end);
      } catch (NumberFormatException ex) {
        throw new IllegalStateException("Malformed MySQL GTID interval: " + fullEntry, ex);
      }
    }

    private static List<GtidInterval> mergeIntervals(List<GtidInterval> intervals) {
      intervals.sort(Comparator.comparingLong(GtidInterval::start));
      List<GtidInterval> merged = new ArrayList<>(intervals.size());
      GtidInterval current = intervals.getFirst();
      for (int index = 1; index < intervals.size(); index++) {
        GtidInterval next = intervals.get(index);
        if (next.start() - 1L <= current.end()) {
          current = new GtidInterval(current.start(), Math.max(current.end(), next.end()));
        } else {
          merged.add(current);
          current = next;
        }
      }
      merged.add(current);
      return List.copyOf(merged);
    }

    private boolean isSubsetOf(ParsedGtidSet superset) {
      for (Map.Entry<String, List<GtidInterval>> entry : intervalsByScope.entrySet()) {
        List<GtidInterval> superIntervals = superset.intervalsByScope.get(entry.getKey());
        if (superIntervals == null) {
          return false;
        }
        int superIndex = 0;
        for (GtidInterval needed : entry.getValue()) {
          while (superIndex < superIntervals.size()
              && superIntervals.get(superIndex).end() < needed.start()) {
            superIndex++;
          }
          if (superIndex >= superIntervals.size()) {
            return false;
          }
          GtidInterval candidate = superIntervals.get(superIndex);
          if (candidate.start() > needed.start() || candidate.end() < needed.end()) {
            return false;
          }
        }
      }
      return true;
    }
  }

  private record ParsedBinlogFilename(String prefix, long sequence) {
    static ParsedBinlogFilename parse(String filename) {
      Objects.requireNonNull(filename, "filename");
      int dot = filename.lastIndexOf('.');
      if (dot <= 0 || dot == filename.length() - 1) {
        throw new IllegalStateException(
            "MySQL binlog filename must have the form <prefix>.<numeric-sequence> but was: "
                + filename);
      }
      String suffix = filename.substring(dot + 1);
      long sequence;
      try {
        sequence = Long.parseUnsignedLong(suffix);
      } catch (NumberFormatException ex) {
        throw new IllegalStateException(
            "MySQL binlog filename suffix must be a non-negative integer but was: " + filename,
            ex);
      }
      return new ParsedBinlogFilename(filename.substring(0, dot), sequence);
    }
  }

  @Override
  public String toString() {
    return displayValue();
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private static String normalizeOptional(String value) {
    if (value == null || value.isBlank()) {
      return null;
    }
    return value;
  }
}
