package io.github.aandreakis.dblog.core.schema;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class AdaptiveColumnDecodeSupportTests {
  @Test
  void keepsIntegerFamilyForVeryLargeIntegralValues() {
    ColumnDefinition column =
        new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false);

    AdaptiveColumnDecodeSupport.DecodedColumn decoded =
        AdaptiveColumnDecodeSupport.decode(column, new java.math.BigInteger("9223372036854775808"));

    assertThat(decoded.column().neutralType()).isEqualTo(NeutralColumnType.INTEGER);
    assertThat(decoded.value()).isEqualTo(new java.math.BigInteger("9223372036854775808"));
  }

  @Test
  void widensIntegerToStringWhenObservedValueStopsLookingNumeric() {
    ColumnDefinition column =
        new ColumnDefinition("id", "bigint", NeutralColumnType.INTEGER, true, false);

    AdaptiveColumnDecodeSupport.DecodedColumn decoded =
        AdaptiveColumnDecodeSupport.decode(column, "not-a-number");

    assertThat(decoded.column().neutralType()).isEqualTo(NeutralColumnType.STRING);
    assertThat(decoded.value()).isEqualTo("not-a-number");
  }

  @Test
  void widensTimestampToStringWhenObservedValueCannotBeParsedAsTemporal() {
    ColumnDefinition column =
        new ColumnDefinition("updated_at", "timestamp", NeutralColumnType.TIMESTAMP, false, true);

    AdaptiveColumnDecodeSupport.DecodedColumn decoded =
        AdaptiveColumnDecodeSupport.decode(column, "not-a-timestamp");

    assertThat(decoded.column().neutralType()).isEqualTo(NeutralColumnType.STRING);
    assertThat(decoded.value()).isEqualTo("not-a-timestamp");
  }

  @Test
  void widensBooleanToIntegerWhenObservedValueNeedsIntegerFamily() {
    ColumnDefinition column =
        new ColumnDefinition("flag", "tinyint(1)", NeutralColumnType.BOOLEAN, false, true);

    AdaptiveColumnDecodeSupport.DecodedColumn decoded =
        AdaptiveColumnDecodeSupport.decode(column, 7);

    assertThat(decoded.column().neutralType()).isEqualTo(NeutralColumnType.INTEGER);
    assertThat(decoded.value()).isEqualTo(7L);
  }

  @Test
  void infersDateAndTimeForJdbcSqlDateAndSqlTimeInsteadOfDegradingToString() {
    ColumnDefinition driftedColumn =
        new ColumnDefinition("event_temporal", "timestamp", NeutralColumnType.TIMESTAMP, false, true);

    AdaptiveColumnDecodeSupport.DecodedColumn decodedDate =
        AdaptiveColumnDecodeSupport.decode(driftedColumn, java.sql.Date.valueOf("2026-04-12"));
    assertThat(decodedDate.column().neutralType()).isEqualTo(NeutralColumnType.DATE);
    assertThat(decodedDate.value()).isEqualTo(java.time.LocalDate.of(2026, 4, 12));

    AdaptiveColumnDecodeSupport.DecodedColumn decodedTime =
        AdaptiveColumnDecodeSupport.decode(driftedColumn, java.sql.Time.valueOf("10:15:30"));
    assertThat(decodedTime.column().neutralType()).isEqualTo(NeutralColumnType.TIME);
    assertThat(decodedTime.value()).isEqualTo(java.time.LocalTime.of(10, 15, 30));

    ColumnDefinition integerColumn =
        new ColumnDefinition("legacy_id", "int", NeutralColumnType.INTEGER, false, true);
    java.sql.Timestamp timestamp =
        java.sql.Timestamp.from(java.time.Instant.parse("2026-04-12T10:15:30Z"));
    AdaptiveColumnDecodeSupport.DecodedColumn decodedTimestamp =
        AdaptiveColumnDecodeSupport.decode(integerColumn, timestamp);
    assertThat(decodedTimestamp.column().neutralType()).isEqualTo(NeutralColumnType.TIMESTAMP);
    assertThat(decodedTimestamp.value()).isEqualTo(java.time.Instant.parse("2026-04-12T10:15:30Z"));
  }

  @Test
  void keepsFloatAndDecimalFamilyForNonFiniteDoubleValues() {
    ColumnDefinition floatCol =
        new ColumnDefinition("score", "double precision", NeutralColumnType.FLOAT, false, true);
    ColumnDefinition decimalCol =
        new ColumnDefinition("amount", "numeric", NeutralColumnType.DECIMAL, false, true);

    for (Object raw : java.util.List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, "NaN", "-Infinity")) {
      AdaptiveColumnDecodeSupport.DecodedColumn decodedFloat =
          AdaptiveColumnDecodeSupport.decode(floatCol, raw);
      assertThat(decodedFloat.column().neutralType()).isEqualTo(NeutralColumnType.FLOAT);
      assertThat(decodedFloat.value()).isInstanceOf(Double.class);
      assertThat(Double.isFinite((Double) decodedFloat.value())).isFalse();

      AdaptiveColumnDecodeSupport.DecodedColumn decodedDecimal =
          AdaptiveColumnDecodeSupport.decode(decimalCol, raw);
      assertThat(decodedDecimal.column().neutralType()).isEqualTo(NeutralColumnType.DECIMAL);
      assertThat(decodedDecimal.value()).isInstanceOf(Double.class);
      assertThat(Double.isFinite((Double) decodedDecimal.value())).isFalse();
    }
  }
}
