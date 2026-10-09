package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.adapter.api.ProtocolDriftException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

class PostgresSnapshotTests {
  private static final long TWO_TO_32 = 1L << 32;

  @Test
  void parsesTextFormWithAndWithoutInProgressIds() {
    PostgresSnapshot idle = PostgresSnapshot.parse("756:756:");
    assertThat(idle.xmin()).isEqualTo(756);
    assertThat(idle.xmax()).isEqualTo(756);
    assertThat(idle.inProgress()).isEmpty();

    PostgresSnapshot busy = PostgresSnapshot.parse("100:110:107,101,105");
    assertThat(busy.xmin()).isEqualTo(100);
    assertThat(busy.xmax()).isEqualTo(110);
    assertThat(busy.inProgress()).containsExactly(101, 105, 107);
    assertThat(busy).hasToString("100:110:101,105,107");
  }

  @Test
  void parsesIdsAboveTwoToThe32() {
    long xmin = 5 * TWO_TO_32 + 10;
    PostgresSnapshot snapshot =
        PostgresSnapshot.parse(xmin + ":" + (xmin + 5) + ":" + (xmin + 1));
    assertThat(snapshot.inProgress()).containsExactly(xmin + 1);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(
      strings = {
        "",
        "756",
        "756:756",
        ":756:",
        "756::",
        "756:756:1:2",
        "a:756:",
        "-1:756:",
        "756:755:",
        "100:110:99",
        "100:110:110",
        "100:110:105,",
        "100:110:,105",
        "100:110: 105",
        "100:99999999999999999999:"
      })
  void malformedSnapshotsAreProtocolDrift(String text) {
    assertThatThrownBy(() -> PostgresSnapshot.parse(text))
        .isInstanceOf(ProtocolDriftException.class)
        .isNotInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void finishedMeansBelowXminOrBelowXmaxAndNotInProgress() {
    PostgresSnapshot snapshot = PostgresSnapshot.parse("100:110:101,105");

    assertThat(snapshot.isFinished(99)).isTrue();
    assertThat(snapshot.isFinished(100)).isTrue();
    assertThat(snapshot.isFinished(101)).isFalse();
    assertThat(snapshot.isFinished(104)).isTrue();
    assertThat(snapshot.isFinished(105)).isFalse();
    assertThat(snapshot.isFinished(109)).isTrue();
    assertThat(snapshot.isFinished(110)).as("at xmax: not finished").isFalse();
    assertThat(snapshot.isFinished(111)).as("above xmax: not finished").isFalse();
  }

  @Test
  void mapsThirtyTwoBitIdsWithinTheSameEpoch() {
    PostgresSnapshot snapshot = PostgresSnapshot.parse("1000:1010:1003");

    assertThat(snapshot.toFullTransactionId(1003)).isEqualTo(1003);
    assertThat(snapshot.toFullTransactionId(1009)).isEqualTo(1009);
    // An id at or above xmax (committed in the log, not yet out of the ProcArray) maps forward.
    assertThat(snapshot.toFullTransactionId(1010)).isEqualTo(1010);
    assertThat(snapshot.toFullTransactionId(1500)).isEqualTo(1500);
  }

  @Test
  void mapsIdsAboveTwoToThe31() {
    long base = (1L << 31) + 100; // above 2^31: a negative signed int on the wire
    PostgresSnapshot snapshot = PostgresSnapshot.parse(base + ":" + (base + 10) + ":" + (base + 2));

    assertThat(snapshot.toFullTransactionId(base + 2)).isEqualTo(base + 2);
    assertThat(snapshot.isFinished(snapshot.toFullTransactionId(base + 2))).isFalse();
    assertThat(snapshot.isFinished(snapshot.toFullTransactionId(base + 3))).isTrue();
  }

  @Test
  void mapsAcrossTheThirtyTwoBitWrap() {
    // xmax just past an epoch boundary; a transaction from just before the boundary has a large
    // 32-bit id and belongs to the previous epoch.
    long xmax = 3 * TWO_TO_32 + 5;
    PostgresSnapshot snapshot =
        PostgresSnapshot.parse((xmax - 20) + ":" + xmax + ":" + (xmax - 10) + "," + (xmax - 2));

    long beforeWrap32 = TWO_TO_32 - 5; // full id 3 * 2^32 - 5 = xmax - 10
    assertThat(snapshot.toFullTransactionId(beforeWrap32)).isEqualTo(xmax - 10);
    assertThat(snapshot.isFinished(xmax - 10)).isFalse();

    long afterWrap32 = 3; // full id 3 * 2^32 + 3 = xmax - 2
    assertThat(snapshot.toFullTransactionId(afterWrap32)).isEqualTo(xmax - 2);

    long finishedBeforeWrap32 = TWO_TO_32 - 1; // full id xmax - 6, not in progress
    assertThat(snapshot.isFinished(snapshot.toFullTransactionId(finishedBeforeWrap32))).isTrue();

    // Ahead of xmax across the boundary from the other side.
    PostgresSnapshot beforeBoundary =
        PostgresSnapshot.parse((3 * TWO_TO_32 - 8) + ":" + (3 * TWO_TO_32 - 4) + ":");
    assertThat(beforeBoundary.toFullTransactionId(2)).isEqualTo(3 * TWO_TO_32 + 2);
    assertThat(beforeBoundary.isFinished(3 * TWO_TO_32 + 2)).isFalse();
  }

  @Test
  void mappingBeforeTheFirstTransactionIdIsProtocolDrift() {
    PostgresSnapshot snapshot = PostgresSnapshot.parse("700:756:");

    assertThatThrownBy(() -> snapshot.toFullTransactionId(TWO_TO_32 - 10))
        .isInstanceOf(ProtocolDriftException.class);
  }
}
