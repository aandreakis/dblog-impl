package io.github.aandreakis.dblog.core.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.core.model.PrimaryKeyHash;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.BitSet;
import java.util.TimeZone;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PrimaryKeyValueTests {
  private static final ColumnDefinition BINARY_PK =
      new ColumnDefinition("id", "varbinary(16)", NeutralColumnType.BINARY, true, false);
  private static final ColumnDefinition TIMESTAMP_PK =
      new ColumnDefinition("created_at", "timestamp", NeutralColumnType.TIMESTAMP, true, false);
  private static final ColumnDefinition UUID_PK =
      new ColumnDefinition("uuid_value", "uuid", NeutralColumnType.UUID, true, false);
  private static final ColumnDefinition BOOLEAN_PK =
      new ColumnDefinition("enabled", "boolean", NeutralColumnType.BOOLEAN, true, false);
  private static final ColumnDefinition INTEGER_PK =
      new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false);
  private static final ColumnDefinition DECIMAL_PK =
      new ColumnDefinition("amount", "decimal(18,4)", NeutralColumnType.DECIMAL, true, false);
  private static final ColumnDefinition DATE_PK =
      new ColumnDefinition("created_on", "date", NeutralColumnType.DATE, true, false);
  private static final ColumnDefinition TIME_PK =
      new ColumnDefinition("created_at", "time", NeutralColumnType.TIME, true, false);

  @Test
  void supportsDeterministicBinaryUuidAndDecimalCanonicalization() {
    PrimaryKeyValue binaryLow =
        PrimaryKeyValue.fromColumn(BINARY_PK, ByteBuffer.wrap(new byte[] {0x00, (byte) 0xFF}));
    PrimaryKeyValue binaryHigh = PrimaryKeyValue.fromLiteral(BINARY_PK, "0100");
    PrimaryKeyValue uuidLow =
        PrimaryKeyValue.fromColumn(UUID_PK, UUID.fromString("00000000-0000-0000-0000-000000000001"));
    PrimaryKeyValue uuidHigh =
        PrimaryKeyValue.fromLiteral(UUID_PK, "00000000-0000-0000-0000-000000000002");
    PrimaryKeyValue integerValue = PrimaryKeyValue.fromColumn(INTEGER_PK, new BigDecimal("42.0"));
    PrimaryKeyValue decimalValue = PrimaryKeyValue.fromLiteral(DECIMAL_PK, "10.5000");

    assertThat(binaryLow.literal()).isEqualTo("00ff");
    assertThat(binaryLow.compareTo(binaryHigh)).isLessThan(0);
    assertThat(uuidLow.compareTo(uuidHigh)).isLessThan(0);
    assertThat(integerValue.literal()).isEqualTo("42");
    assertThat(decimalValue.literal()).isEqualTo("10.5");
  }

  /**
   * The chunk readers put the raw driver value straight into the primary-key row — {@code
   * readPrimaryKeyTuple} does not run it through {@link NeutralValueNormalizer} — so this class
   * has to preserve the millisecond field itself. Losing it truncates the bound returned by {@code
   * tableScanUpperBoundPrimaryKeyTuple}, which is bound into the chunk SQL as {@code pk <= ?}, so
   * rows in the truncated remainder at the tail of the scan are never dumped.
   *
   * <p>This closes the gap on PostgreSQL. On MySQL it only narrows it from one second to one
   * millisecond: Connector/J itself truncates microseconds, so the final sub-millisecond window of
   * a MySQL {@code TIME(4..6)} primary key is still not dumped.
   */
  @Test
  void keepsSubSecondPrecisionInTimePrimaryKeyValues() {
    Time driverValue = Time.valueOf(LocalTime.of(1, 2, 3));
    driverValue.setTime(driverValue.getTime() + 750);

    assertThat(PrimaryKeyValue.fromColumn(TIME_PK, driverValue).literal())
        .isEqualTo("01:02:03.750");
  }

  /**
   * Same raw-value hazard as {@link #keepsSubSecondPrecisionInTimePrimaryKeyValues}: chunk readers
   * hand the driver value straight to this class, so a {@code float4} key reached through {@code
   * tableScanUpperBoundPrimaryKeyTuple} must normalize to the same literal as the chunk row's own
   * key, which goes through {@link NeutralValueNormalizer}. Widening the Float to a double first
   * yields 0.10000000149011612 and the two disagree.
   */
  @Test
  void normalizesFloatPrimaryKeysThroughTheShortestRoundTrippingDecimal() {
    ColumnDefinition floatPk =
        new ColumnDefinition("score", "real", NeutralColumnType.FLOAT, true, false);

    assertThat(PrimaryKeyValue.fromColumn(floatPk, 0.1f).literal())
        .isEqualTo(
            PrimaryKeyValue.fromColumn(
                    floatPk, NeutralValueNormalizer.normalizeDecimalValue(0.1f))
                .literal())
        .isEqualTo("0.1");
  }

  @Test
  void normalizesDateTimeAndRejectsInconsistentTimestampRepresentations() {
    PrimaryKeyValue dateValue =
        PrimaryKeyValue.fromColumn(DATE_PK, Date.valueOf(LocalDate.of(2026, 4, 3)));
    PrimaryKeyValue timeValue =
        PrimaryKeyValue.fromColumn(TIME_PK, Time.valueOf(LocalTime.of(1, 2, 3)));
    PrimaryKeyValue instantValue =
        PrimaryKeyValue.fromColumn(TIMESTAMP_PK, OffsetDateTime.parse("2026-04-03T01:02:03+02:00"));
    PrimaryKeyValue localValue =
        PrimaryKeyValue.fromColumn(TIMESTAMP_PK, LocalDateTime.parse("2026-03-25T00:00:00"));

    assertThat(dateValue.literal()).isEqualTo("2026-04-03");
    assertThat(timeValue.literal()).isEqualTo("01:02:03");
    assertThat(instantValue.literal()).isEqualTo(Instant.parse("2026-04-02T23:02:03Z").toString());
    assertThatThrownBy(() -> instantValue.compareTo(localValue))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("inconsistent representations");
  }

  @Test
  void rejectsInvalidRepresentations() {
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(BOOLEAN_PK, "yes"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("invalid boolean primary key value");
    assertThatThrownBy(() -> PrimaryKeyValue.fromColumn(INTEGER_PK, new BigDecimal("42.5")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must be integral");
    assertThatThrownBy(() -> PrimaryKeyValue.fromColumn(TIMESTAMP_PK, new Object()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("unsupported timestamp primary key value");
  }

  @Test
  void normalizesZoneLessTimestampColumnsToLocalDateTimeInNonUtcZone() {
    TimeZone originalDefault = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"));
    try {
      ColumnDefinition pgTimestampWithoutTz =
          new ColumnDefinition(
              "event_ts",
              "timestamp(6) without time zone",
              NeutralColumnType.TIMESTAMP,
              true,
              false);
      ColumnDefinition mysqlDatetime =
          new ColumnDefinition("occurred_at", "datetime(3)", NeutralColumnType.TIMESTAMP, true, false);
      LocalDateTime wallClock = LocalDateTime.parse("2026-04-12T10:15:30.123");
      Timestamp sqlTimestamp = Timestamp.valueOf(wallClock);

      PrimaryKeyValue fromSqlTimestamp = PrimaryKeyValue.fromColumn(pgTimestampWithoutTz, sqlTimestamp);
      PrimaryKeyValue fromSpaceLiteral =
          PrimaryKeyValue.fromLiteral(pgTimestampWithoutTz, "2026-04-12 10:15:30.123");
      Object hotPathValue = PrimaryKeyValue.normalizedValueFor(pgTimestampWithoutTz, sqlTimestamp);

      assertThat(fromSqlTimestamp.normalizedValue()).isEqualTo(wallClock);
      assertThat(hotPathValue).isEqualTo(wallClock);
      assertThat(fromSqlTimestamp.literal()).isEqualTo("2026-04-12T10:15:30.123");
      assertThat(fromSqlTimestamp.compareTo(fromSpaceLiteral)).isZero();

      java.util.Date mysqlBinlogDate =
          new java.util.Date(Instant.parse("2026-04-12T10:15:30.123Z").toEpochMilli());
      assertThat(PrimaryKeyValue.fromColumn(mysqlDatetime, mysqlBinlogDate).normalizedValue())
          .isEqualTo(wallClock);
      assertThat(PrimaryKeyValue.normalizedValueFor(mysqlDatetime, mysqlBinlogDate))
          .isEqualTo(wallClock);
    } finally {
      TimeZone.setDefault(originalDefault);
    }
  }

  @Test
  void parsesSpaceSeparatedAndShortOffsetTimestampLiteralsAndZonedDateTime() {
    ColumnDefinition pgTimestamptz =
        new ColumnDefinition(
            "created_at", "timestamp(6) with time zone", NeutralColumnType.TIMESTAMP, true, false);
    Instant expected = Instant.parse("2026-04-12T10:15:30Z");

    assertThat(PrimaryKeyValue.fromLiteral(pgTimestamptz, "2026-04-12 10:15:30+00").normalizedValue())
        .isEqualTo(expected);
    assertThat(PrimaryKeyValue.fromLiteral(pgTimestamptz, "2026-04-12 12:15:30+02").normalizedValue())
        .isEqualTo(expected);
    assertThat(
            PrimaryKeyValue.fromLiteral(pgTimestamptz, "2026-04-12 15:45:30+0530").normalizedValue())
        .isEqualTo(expected);
    assertThat(
            PrimaryKeyValue.fromColumn(
                    pgTimestamptz, ZonedDateTime.parse("2026-04-12T12:15:30+02:00[Europe/Berlin]"))
                .normalizedValue())
        .isEqualTo(expected);
    assertThat(
            PrimaryKeyValue.fromLiteral(NeutralColumnType.TIMESTAMP, "2026-04-12T10:15:30Z")
                .normalizedValue())
        .isEqualTo(expected);
    assertThat(
            PrimaryKeyValue.fromLiteral(NeutralColumnType.TIMESTAMP, "2026-04-12T10:15:30")
                .normalizedValue())
        .isEqualTo(LocalDateTime.parse("2026-04-12T10:15:30"));
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(pgTimestamptz, "not-a-timestamp"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("invalid timestamp primary key literal");
  }

  @Test
  void normalizesBitSetBinaryPrimaryKeysToFixedWidthBigEndianBytes() {
    ColumnDefinition bit16Pk =
        new ColumnDefinition("flags", "bit(16)", NeutralColumnType.BINARY, true, false);
    BitSet bit9 = new BitSet();
    bit9.set(9);

    PrimaryKeyValue fromBitSet = PrimaryKeyValue.fromColumn(bit16Pk, bit9);
    assertThat((byte[]) fromBitSet.normalizedValue()).containsExactly((byte) 0x02, (byte) 0x00);
    assertThat(fromBitSet.literal()).isEqualTo("0200");
    assertThat((byte[]) PrimaryKeyValue.normalizedValueFor(bit16Pk, bit9))
        .containsExactly((byte) 0x02, (byte) 0x00);

    PrimaryKeyValue fromZeroBitSet = PrimaryKeyValue.fromColumn(bit16Pk, new BitSet());
    assertThat((byte[]) fromZeroBitSet.normalizedValue()).containsExactly((byte) 0x00, (byte) 0x00);
    assertThat(fromZeroBitSet.literal()).isEqualTo("0000");
  }

  @Test
  void wrapsMalformedDateTimeAndTimestampLiteralsAsIllegalArgumentException() {
    ColumnDefinition pgTimestampWithoutTz =
        new ColumnDefinition(
            "event_ts", "timestamp without time zone", NeutralColumnType.TIMESTAMP, true, false);

    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(DATE_PK, "not-a-date"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasCauseInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("invalid date primary key literal")
        .hasMessageContaining("created_on")
        .hasMessageContaining("not-a-date");
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(NeutralColumnType.DATE, "2026-13-45"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasCauseInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("2026-13-45");
    assertThatThrownBy(() -> PrimaryKeyValue.normalizedValueFor(DATE_PK, "bad-date"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasCauseInstanceOf(DateTimeParseException.class);

    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(TIME_PK, "not-a-time"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasCauseInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("invalid time primary key literal")
        .hasMessageContaining("created_at")
        .hasMessageContaining("not-a-time");
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(NeutralColumnType.TIME, "25:99:99"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasCauseInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("25:99:99");
    assertThatThrownBy(() -> PrimaryKeyValue.normalizedValueFor(TIME_PK, "2026-01-01Tbad"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasCauseInstanceOf(DateTimeParseException.class);

    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(TIMESTAMP_PK, "not-a-timestamp"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("invalid timestamp primary key literal")
        .hasMessageContaining("created_at")
        .hasMessageContaining("not-a-timestamp");
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(pgTimestampWithoutTz, "not-a-local-ts"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("invalid timestamp primary key literal")
        .hasMessageContaining("event_ts")
        .hasMessageContaining("not-a-local-ts");
    assertThatThrownBy(() -> PrimaryKeyValue.normalizedValueFor(TIMESTAMP_PK, "bad-ts"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("created_at")
        .hasMessageContaining("bad-ts");
  }

  @Test
  void rejectsExtremeScientificNotationDecimalPrimaryKeyLiteralsWithoutExpansionOverflow() {
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(DECIMAL_PK, "1E+70000"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeding maximum length");
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(DECIMAL_PK, "1E-70000"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeding maximum length");
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(DECIMAL_PK, "1E+500000000"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeding maximum length");
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(DECIMAL_PK, "10E+2147483647"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(PrimaryKeyValue.fromLiteral(DECIMAL_PK, "1E+10").literal())
        .isEqualTo("10000000000");
  }

  @Test
  void normalizesBooleanPrimaryKeysFromBitSetByteArrayAndZeroOneIntegralsOnly() {
    BitSet bitZero = new BitSet();
    BitSet bitOne = new BitSet();
    bitOne.set(0);

    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, bitZero).normalizedValue()).isEqualTo(false);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, bitOne).normalizedValue()).isEqualTo(true);
    assertThat(PrimaryKeyValue.normalizedValueFor(BOOLEAN_PK, bitOne)).isEqualTo(true);

    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, new byte[0]).normalizedValue())
        .isEqualTo(false);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, new byte[] {0}).normalizedValue())
        .isEqualTo(false);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, new byte[] {1}).normalizedValue())
        .isEqualTo(true);
    assertThat(PrimaryKeyValue.normalizedValueFor(BOOLEAN_PK, new byte[] {1})).isEqualTo(true);

    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, (byte) 0).normalizedValue()).isEqualTo(false);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, (byte) 1).normalizedValue()).isEqualTo(true);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, (short) 0).normalizedValue())
        .isEqualTo(false);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, (short) 1).normalizedValue()).isEqualTo(true);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, 0).normalizedValue()).isEqualTo(false);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, 1).normalizedValue()).isEqualTo(true);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, 0L).normalizedValue()).isEqualTo(false);
    assertThat(PrimaryKeyValue.fromColumn(BOOLEAN_PK, 1L).normalizedValue()).isEqualTo(true);

    assertThatThrownBy(() -> PrimaryKeyValue.fromColumn(BOOLEAN_PK, 2))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("invalid boolean primary key value");
    assertThatThrownBy(() -> PrimaryKeyValue.fromColumn(BOOLEAN_PK, -1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("invalid boolean primary key value");
    assertThatThrownBy(() -> PrimaryKeyValue.fromLiteral(BOOLEAN_PK, "1"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("invalid boolean primary key value");
  }

  @Test
  void supportsNonFiniteFloatAndDecimalPrimaryKeysWithPostgresBtreeOrderingAndNanEquality() {
    ColumnDefinition floatPk =
        new ColumnDefinition("score", "double precision", NeutralColumnType.FLOAT, true, false);

    PrimaryKeyValue negInf = PrimaryKeyValue.fromColumn(floatPk, Double.NEGATIVE_INFINITY);
    PrimaryKeyValue finiteNeg = PrimaryKeyValue.fromColumn(floatPk, -1000.5d);
    PrimaryKeyValue finitePos = PrimaryKeyValue.fromColumn(floatPk, 42.25d);
    PrimaryKeyValue posInf = PrimaryKeyValue.fromColumn(floatPk, Float.POSITIVE_INFINITY);
    PrimaryKeyValue nanFromDouble = PrimaryKeyValue.fromColumn(floatPk, Double.NaN);
    PrimaryKeyValue nanFromFloat = PrimaryKeyValue.fromColumn(floatPk, Float.NaN);
    PrimaryKeyValue nanFromLiteral = PrimaryKeyValue.fromLiteral(floatPk, "NaN");
    PrimaryKeyValue decimalNan = PrimaryKeyValue.fromLiteral(DECIMAL_PK, "NaN");
    PrimaryKeyValue decimalPosInf = PrimaryKeyValue.fromLiteral(DECIMAL_PK, "Infinity");
    PrimaryKeyValue decimalNegInf = PrimaryKeyValue.fromLiteral(DECIMAL_PK, "-Infinity");

    assertThat(negInf.literal()).isEqualTo("-Infinity");
    assertThat(posInf.literal()).isEqualTo("Infinity");
    assertThat(nanFromDouble.literal()).isEqualTo("NaN");
    assertThat(nanFromDouble.normalizedValue()).isEqualTo(Double.NaN);
    assertThat(decimalNan.literal()).isEqualTo("NaN");
    assertThat(decimalPosInf.literal()).isEqualTo("Infinity");
    assertThat(decimalNegInf.literal()).isEqualTo("-Infinity");

    assertThat(nanFromDouble).isEqualTo(nanFromFloat).isEqualTo(nanFromLiteral);
    assertThat(nanFromDouble.hashCode()).isEqualTo(nanFromLiteral.hashCode());
    assertThat(nanFromDouble.compareTo(nanFromLiteral)).isZero();

    PrimaryKeyHash hashA = PrimaryKeyHash.of(new Object[] {PrimaryKeyValue.normalizedValueFor(floatPk, Double.NaN)});
    PrimaryKeyHash hashB = PrimaryKeyHash.of(new Object[] {PrimaryKeyValue.normalizedValueFor(floatPk, "NaN")});
    assertThat(hashA).isEqualTo(hashB);
    assertThat(hashA.hashCode()).isEqualTo(hashB.hashCode());

    assertThat(negInf.compareTo(finiteNeg)).isLessThan(0);
    assertThat(finiteNeg.compareTo(finitePos)).isLessThan(0);
    assertThat(finitePos.compareTo(posInf)).isLessThan(0);
    assertThat(posInf.compareTo(nanFromDouble)).isLessThan(0);
    assertThat(negInf.compareTo(negInf)).isZero();
    assertThat(posInf.compareTo(posInf)).isZero();

    assertThat(decimalNegInf.compareTo(PrimaryKeyValue.fromLiteral(DECIMAL_PK, "0"))).isLessThan(0);
    assertThat(PrimaryKeyValue.fromLiteral(DECIMAL_PK, "0").compareTo(decimalPosInf)).isLessThan(0);
    assertThat(decimalPosInf.compareTo(decimalNan)).isLessThan(0);
  }
}
