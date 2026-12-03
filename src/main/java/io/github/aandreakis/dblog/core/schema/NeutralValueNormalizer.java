package io.github.aandreakis.dblog.core.schema;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLXML;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Dialect-free normalization of supported row payload values. Callers that receive raw wire
 * forms requiring dialect-specific decoding (notably MySQL's binary JSON format) must decode
 * first via their adapter's {@link io.github.aandreakis.dblog.adapter.api.ValueDecoder} and then
 * pass the decoded form through this normalizer.
 */
public final class NeutralValueNormalizer {
  // Precompiled: normalizeOffsetSuffix runs per value on the pgoutput TIMETZ row path, and
  // String#matches recompiles the pattern on every call.
  private static final Pattern SHORT_OFFSET_SUFFIX = Pattern.compile(".*[+-]\\d{2}$");
  private static final Pattern COMPACT_OFFSET_SUFFIX = Pattern.compile(".*[+-]\\d{4}$");

  private NeutralValueNormalizer() {}

  public static Object normalize(ColumnDefinition column, Object value) {
    Objects.requireNonNull(column, "column");
    if (value == null) {
      return null;
    }
    return switch (column.neutralType()) {
      case BOOLEAN -> normalizeBooleanValue(value);
      case INTEGER -> normalizeIntegerValue(value);
      case FLOAT, DECIMAL -> normalizeNumericValue(value);
      case STRING, ENUM_STRING -> normalizeStringLikeValue(value);
      case JSON -> normalizeJsonValue(value);
      case XML -> normalizeStringLikeValue(value);
      case BINARY -> normalizeBinaryValue(column, value);
      case DATE -> normalizeDateValue(value);
      case TIME -> normalizeTimeValue(value);
      case TIMESTAMP -> normalizeTimestampValue(column, value);
      case UUID -> normalizeUuidValue(value);
      case UNSUPPORTED -> value;
    };
  }

  public static Boolean normalizeBooleanValue(Object value) {
    if (value instanceof Boolean bool) {
      return bool;
    }
    if (value instanceof Number number) {
      return number.longValue() != 0L;
    }
    if (value instanceof BitSet bits) {
      // MySQL BIT(1) is decoded as java.util.BitSet by mysql-binlog-connector-java. Empty
      // bitset or bit 0 clear ⇒ false; bit 0 set ⇒ true. Without this branch the binlog
      // path for any captured table with a BIT(1) column crashes with the "Unsupported
      // boolean value representation: {}" error the leak-hunt reproduced live.
      return bits.get(0);
    }
    if (value instanceof byte[] bytes) {
      // Some source representations hand BIT(1) over as a single-byte array where the
      // low bit holds the value. Treat empty as false to match BitSet semantics above.
      return bytes.length > 0 && (bytes[0] & 1) != 0;
    }
    String normalized = String.valueOf(value).trim().toLowerCase(java.util.Locale.ROOT);
    return switch (normalized) {
      case "t", "true", "1", "yes", "on" -> true;
      case "f", "false", "0", "no", "off" -> false;
      default ->
          throw new IllegalStateException("Unsupported boolean value representation: " + value);
    };
  }

  public static Object normalizeIntegerValue(Object value) {
    BigInteger integer;
    if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
      integer = BigInteger.valueOf(((Number) value).longValue());
    } else if (value instanceof BigInteger bigInteger) {
      integer = bigInteger;
    } else if (value instanceof BigDecimal bigDecimal) {
      integer = bigDecimal.toBigIntegerExact();
    } else if (value instanceof Number number) {
      integer = BigDecimal.valueOf(number.doubleValue()).toBigIntegerExact();
    } else {
      integer = new BigInteger(String.valueOf(value));
    }
    if (integer.bitLength() <= 63) {
      return integer.longValueExact();
    }
    return integer;
  }

  /**
   * Normalizes finite numeric values to {@link BigDecimal} and IEEE-754 / PostgreSQL non-finite
   * values ({@code NaN}, {@code +Infinity}, {@code -Infinity}) to canonical {@link Double} values
   * so chunk JDBC reads and log text decoding agree identically across capture origins.
   */
  public static Object normalizeNumericValue(Object value) {
    if (value instanceof Float floatValue) {
      if (!Float.isFinite(floatValue)) {
        return Double.valueOf(floatValue);
      }
      return new BigDecimal(Float.toString(floatValue));
    }
    if (value instanceof Double doubleValue) {
      if (!Double.isFinite(doubleValue)) {
        return doubleValue;
      }
      return BigDecimal.valueOf(doubleValue);
    }
    if (value instanceof BigDecimal bigDecimal) {
      return bigDecimal;
    }
    if (value instanceof BigInteger bigInteger) {
      return new BigDecimal(bigInteger);
    }
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long) {
      return BigDecimal.valueOf(((Number) value).longValue());
    }
    if (value instanceof Number number) {
      double doubleValue = number.doubleValue();
      if (!Double.isFinite(doubleValue)) {
        return Double.valueOf(doubleValue);
      }
      return BigDecimal.valueOf(doubleValue);
    }
    String text = String.valueOf(value).trim();
    Double nonFinite = parseNonFiniteNumericToken(text);
    if (nonFinite != null) {
      return nonFinite;
    }
    return new BigDecimal(text);
  }

  private static Double parseNonFiniteNumericToken(String text) {
    if (text.equalsIgnoreCase("NaN")) {
      return Double.NaN;
    }
    if (text.equalsIgnoreCase("Infinity")
        || text.equalsIgnoreCase("+Infinity")
        || text.equalsIgnoreCase("Inf")
        || text.equalsIgnoreCase("+Inf")) {
      return Double.POSITIVE_INFINITY;
    }
    if (text.equalsIgnoreCase("-Infinity") || text.equalsIgnoreCase("-Inf")) {
      return Double.NEGATIVE_INFINITY;
    }
    return null;
  }

  public static BigDecimal normalizeDecimalValue(Object value) {
    if (value instanceof BigDecimal bigDecimal) {
      return bigDecimal;
    }
    if (value instanceof BigInteger bigInteger) {
      return new BigDecimal(bigInteger);
    }
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long) {
      return BigDecimal.valueOf(((Number) value).longValue());
    }
    if (value instanceof Float floatValue) {
      // Widening a float to a double first exposes the binary representation error (0.1f becomes
      // 0.10000000149011612), so a float4 column would normalize differently depending on whether
      // it arrived as a driver Float on the chunk path or as text on the log path, and in-window
      // collision suppression would stop matching. Float.toString gives the shortest decimal that
      // round-trips — the same value the text path parses.
      return new BigDecimal(Float.toString(floatValue));
    }
    if (value instanceof Number number) {
      return BigDecimal.valueOf(number.doubleValue());
    }
    return new BigDecimal(String.valueOf(value));
  }

  public static String normalizeStringLikeValue(Object value) {
    if (value instanceof SQLXML sqlxml) {
      try {
        return sqlxml.getString();
      } catch (Exception ex) {
        throw new IllegalStateException("Failed to read SQLXML value", ex);
      }
    }
    if (value instanceof byte[] bytes) {
      return new String(bytes, StandardCharsets.UTF_8);
    }
    if (value instanceof ByteBuffer byteBuffer) {
      ByteBuffer duplicate = byteBuffer.duplicate();
      byte[] bytes = new byte[duplicate.remaining()];
      duplicate.get(bytes);
      return new String(bytes, StandardCharsets.UTF_8);
    }
    return String.valueOf(value);
  }

  public static String normalizeJsonValue(Object value) {
    // byte[] / ByteBuffer are treated as UTF-8 JSON text — the default dialect-free shape JDBC
    // drivers and sink coercion paths deliver. Adapters whose wire format is NOT UTF-8 JSON
    // (notably MySQL's binary binlog JSON) must decode via SourceDialect.valueDecoder() BEFORE
    // calling this method; otherwise the raw bytes will be misinterpreted as UTF-8.
    return normalizeStringLikeValue(value);
  }

  public static byte[] normalizeBinaryValue(ColumnDefinition column, Object value) {
    Objects.requireNonNull(column, "column");
    if (value instanceof BitSet bits) {
      return normalizeBitSetValue(bits, parseDeclaredBitWidth(column.sourceType()));
    }
    return normalizeBinaryValue(value);
  }

  public static byte[] normalizeBinaryValue(Object value) {
    if (value instanceof byte[] bytes) {
      return bytes.clone();
    }
    if (value instanceof ByteBuffer byteBuffer) {
      ByteBuffer duplicate = byteBuffer.duplicate();
      byte[] bytes = new byte[duplicate.remaining()];
      duplicate.get(bytes);
      return bytes;
    }
    if (value instanceof BitSet bits) {
      return normalizeBitSetValue(bits, 0);
    }
    if (value instanceof String stringValue) {
      if (stringValue.startsWith("\\x") || stringValue.startsWith("\\X")) {
        return HexFormat.of().parseHex(stringValue.substring(2));
      }
      return stringValue.getBytes(StandardCharsets.ISO_8859_1);
    }
    throw new IllegalStateException(
        "Unsupported binary value representation: " + value.getClass().getName());
  }

  /**
   * Converts a bit-indexed {@link BitSet} (bit 0 = LSB, matching {@code mysql-binlog-connector-java}'s
   * {@code deserializeBit}) into a fixed-width big-endian {@code byte[]} matching JDBC {@code BIT(n)}
   * reads. When {@code bitWidth > 0}, the output has at least {@code ceil(bitWidth / 8)} bytes with
   * leading zero padding preserved.
   */
  public static byte[] normalizeBitSetValue(BitSet bits, int bitWidth) {
    Objects.requireNonNull(bits, "bits");
    if (bitWidth < 0) {
      throw new IllegalArgumentException("bitWidth must be >= 0");
    }
    int effectiveBitWidth = bitWidth > 0 ? Math.max(bitWidth, bits.length()) : bits.length();
    int byteLength = (effectiveBitWidth + 7) >>> 3;
    byte[] result = new byte[byteLength];
    for (int bitIndex = bits.nextSetBit(0);
        bitIndex >= 0;
        bitIndex = bits.nextSetBit(bitIndex + 1)) {
      int byteFromLsb = bitIndex >>> 3;
      int bigEndianIndex = byteLength - 1 - byteFromLsb;
      result[bigEndianIndex] |= (byte) (1 << (bitIndex & 7));
    }
    return result;
  }

  private static int parseDeclaredBitWidth(String sourceType) {
    if (sourceType == null) {
      return 0;
    }
    String normalized = sourceType.trim().toLowerCase(java.util.Locale.ROOT);
    if (!normalized.startsWith("bit")) {
      return 0;
    }
    int index = 3;
    int length = normalized.length();
    while (index < length && Character.isWhitespace(normalized.charAt(index))) {
      index++;
    }
    if (index >= length || normalized.charAt(index) != '(') {
      return 0;
    }
    index++;
    while (index < length && Character.isWhitespace(normalized.charAt(index))) {
      index++;
    }
    int start = index;
    while (index < length && Character.isDigit(normalized.charAt(index))) {
      index++;
    }
    int end = index;
    if (start == end) {
      return 0;
    }
    while (index < length && Character.isWhitespace(normalized.charAt(index))) {
      index++;
    }
    if (index >= length || normalized.charAt(index) != ')') {
      return 0;
    }
    index++;
    if (index < length && !Character.isWhitespace(normalized.charAt(index))) {
      return 0;
    }
    try {
      int width = Integer.parseInt(normalized.substring(start, end));
      return Math.max(0, width);
    } catch (NumberFormatException ignored) {
      return 0;
    }
  }

  public static LocalDate normalizeDateValue(Object value) {
    if (value instanceof LocalDate localDate) {
      return localDate;
    }
    if (value instanceof java.sql.Date sqlDate) {
      return sqlDate.toLocalDate();
    }
    if (value instanceof java.util.Date date) {
      return date.toInstant().atOffset(ZoneOffset.UTC).toLocalDate();
    }
    return LocalDate.parse(String.valueOf(value));
  }

  public static LocalTime normalizeTimeValue(Object value) {
    if (value instanceof LocalTime localTime) {
      return localTime;
    }
    if (value instanceof java.sql.Time sqlTime) {
      // java.sql.Time#toLocalTime drops the millisecond field outright, so a driver that surfaces
      // TIME(n) as java.sql.Time would silently lose sub-second precision the log path keeps.
      // floorMod because the epoch millis are negative for early times in zones ahead of UTC.
      int milliOfSecond = Math.floorMod(sqlTime.getTime(), 1000);
      return sqlTime.toLocalTime().withNano(milliOfSecond * 1_000_000);
    }
    if (value instanceof java.util.Date date) {
      return date.toInstant().atOffset(ZoneOffset.UTC).toLocalTime();
    }
    if (value instanceof OffsetDateTime offsetDateTime) {
      return offsetDateTime.toLocalTime();
    }
    if (value instanceof OffsetTime offsetTime) {
      return offsetTime.toLocalTime();
    }
    return parseLocalTime(String.valueOf(value));
  }

  public static Object normalizeTimestampValue(ColumnDefinition column, Object value) {
    Objects.requireNonNull(column, "column");
    if (isExplicitlyZoneLessTimestamp(column)) {
      return normalizeLocalDateTimeValue(value);
    }
    return normalizeTimestampValue(value);
  }

  public static Object normalizeLocalDateTimeValue(Object value) {
    if (value instanceof LocalDateTime localDateTime) {
      return localDateTime;
    }
    if (value instanceof Timestamp timestamp) {
      return timestamp.toLocalDateTime();
    }
    if (value instanceof java.util.Date date) {
      return Instant.ofEpochMilli(date.getTime()).atOffset(ZoneOffset.UTC).toLocalDateTime();
    }
    if (value instanceof Instant instant) {
      return instant.atOffset(ZoneOffset.UTC).toLocalDateTime();
    }
    if (value instanceof OffsetDateTime offsetDateTime) {
      return offsetDateTime.toLocalDateTime();
    }
    String text = String.valueOf(value).trim();
    if (text.isEmpty()) {
      return text;
    }
    String normalized = normalizeIsoWhitespace(text);
    try {
      return LocalDateTime.parse(normalized);
    } catch (DateTimeParseException ignored) {
    }
    try {
      return OffsetDateTime.parse(normalizeTimestampOffsetSuffix(normalized)).toLocalDateTime();
    } catch (DateTimeParseException ignored) {
    }
    try {
      return Instant.parse(normalized).atOffset(ZoneOffset.UTC).toLocalDateTime();
    } catch (DateTimeParseException ignored) {
    }
    return text;
  }

  public static Object normalizeTimestampValue(Object value) {
    if (value instanceof Instant instant) {
      return instant;
    }
    if (value instanceof OffsetDateTime offsetDateTime) {
      return offsetDateTime.toInstant();
    }
    if (value instanceof Timestamp timestamp) {
      return timestamp.toInstant();
    }
    if (value instanceof java.util.Date date) {
      return date.toInstant();
    }
    if (value instanceof LocalDateTime localDateTime) {
      return localDateTime;
    }
    String text = String.valueOf(value).trim();
    if (text.isEmpty()) {
      return text;
    }
    String normalized = normalizeIsoWhitespace(text);
    try {
      return Instant.parse(normalized);
    } catch (DateTimeParseException ignored) {
    }
    try {
      return OffsetDateTime.parse(normalizeTimestampOffsetSuffix(normalized)).toInstant();
    } catch (DateTimeParseException ignored) {
    }
    try {
      return LocalDateTime.parse(normalized);
    } catch (DateTimeParseException ignored) {
    }
    return text;
  }

  public static UUID normalizeUuidValue(Object value) {
    if (value instanceof UUID uuid) {
      return uuid;
    }
    return UUID.fromString(String.valueOf(value));
  }

  private static LocalTime parseLocalTime(String value) {
    String trimmed = value.trim();
    try {
      return LocalTime.parse(trimmed);
    } catch (DateTimeParseException localTimeFailure) {
      try {
        return OffsetTime.parse(normalizeOffsetSuffix(trimmed)).toLocalTime();
      } catch (DateTimeParseException ignored) {
      }
      String normalized = normalizeIsoWhitespace(trimmed);
      int tIndex = normalized.indexOf('T');
      if (tIndex >= 0 && tIndex + 1 < normalized.length()) {
        String timePart = normalized.substring(tIndex + 1);
        try {
          return LocalTime.parse(timePart);
        } catch (DateTimeParseException ignored) {
          return OffsetTime.parse(normalizeOffsetSuffix(timePart)).toLocalTime();
        }
      }
      throw localTimeFailure;
    }
  }

  private static String normalizeOffsetSuffix(String value) {
    if (SHORT_OFFSET_SUFFIX.matcher(value).matches()) {
      return value + ":00";
    }
    if (COMPACT_OFFSET_SUFFIX.matcher(value).matches()) {
      int offsetStart = value.length() - 5;
      return value.substring(0, offsetStart + 3) + ":" + value.substring(offsetStart + 3);
    }
    return value;
  }

  private static boolean isExplicitlyZoneLessTimestamp(ColumnDefinition column) {
    String normalized = column.sourceType().trim().toLowerCase(java.util.Locale.ROOT);
    return normalized.startsWith("datetime")
        || (normalized.startsWith("timestamp") && normalized.contains("without time zone"));
  }

  private static String normalizeTimestampOffsetSuffix(String value) {
    int tIndex = value.indexOf('T');
    if (tIndex < 0) {
      return value;
    }
    return value.substring(0, tIndex + 1) + normalizeOffsetSuffix(value.substring(tIndex + 1));
  }

  private static String normalizeIsoWhitespace(String text) {
    if (text.indexOf(' ') < 0 || text.indexOf('T') >= 0) {
      return text;
    }
    return text.replace(' ', 'T');
  }
}
