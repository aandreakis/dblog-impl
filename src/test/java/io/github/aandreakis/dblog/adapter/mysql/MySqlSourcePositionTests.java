package io.github.aandreakis.dblog.adapter.mysql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class MySqlSourcePositionTests {
  @Test
  void parsesFormatsAndOrdersPositionsDeterministically() {
    MySqlSourcePosition plain = MySqlSourcePosition.parse("mysql-bin.000001:42");
    MySqlSourcePosition plainNext = MySqlSourcePosition.parse("mysql-bin.000001:43");
    MySqlSourcePosition withGtid = MySqlSourcePosition.parse("mysql-bin.000001:43;gtid=uuid:1-2");

    assertThat(plain.displayValue()).isEqualTo("mysql-bin.000001:42");
    assertThat(withGtid.displayValue()).isEqualTo("mysql-bin.000001:43;gtid=uuid:1-2");
    assertThat(plain.compareTo(plainNext)).isLessThan(0);
    assertThatThrownBy(() -> plain.compareTo(withGtid))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("GTID");
  }

  @Test
  void rejectsMalformedPositionStrings() {
    assertThatThrownBy(() -> MySqlSourcePosition.parse("mysql-bin.000001"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must use the form");
    assertThatThrownBy(() -> MySqlSourcePosition.parse("mysql-bin.000001:42;gtid="))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("gtidSet");
  }

  @Test
  void ordersGtidPositionsAcrossDifferentBinlogFilenamePrefixesOnReplicaFailover() {
    MySqlSourcePosition oldPrimary =
        MySqlSourcePosition.parse(
            "mysql-bin-node1.000042:9000;gtid=24bc785e-9d1b-11ee-b9d1-0242ac120002:1-100");
    MySqlSourcePosition promotedReplica =
        MySqlSourcePosition.parse(
            "mysql-bin-node2.000001:400;gtid=24bc785e-9d1b-11ee-b9d1-0242ac120002:1-100,"
                + "35cd896f-9d1b-11ee-b9d1-0242ac120003:1-1");
    MySqlSourcePosition equivalentOtherPrefix =
        MySqlSourcePosition.parse(
            "mysql-bin-node2.000001:120;gtid=24BC785E-9D1B-11EE-B9D1-0242AC120002:1-50:51-100");
    MySqlSourcePosition taggedBefore =
        MySqlSourcePosition.parse(
            "mysql-bin-node1.000001:100;gtid=24bc785e-9d1b-11ee-b9d1-0242ac120002:tag1:1-5");
    MySqlSourcePosition taggedAfter =
        MySqlSourcePosition.parse(
            "mysql-bin-node2.000001:50;gtid=24bc785e-9d1b-11ee-b9d1-0242ac120002:tag1:1-6");

    assertThat(promotedReplica.compareTo(oldPrimary)).isPositive();
    assertThat(oldPrimary.compareTo(promotedReplica)).isNegative();
    assertThat(equivalentOtherPrefix.compareTo(oldPrimary)).isPositive();
    assertThat(oldPrimary.compareTo(equivalentOtherPrefix)).isNegative();
    assertThat(taggedAfter.compareTo(taggedBefore)).isPositive();
    assertThat(taggedBefore.compareTo(taggedAfter)).isNegative();

    MySqlSourcePosition divergent =
        MySqlSourcePosition.parse(
            "mysql-bin-node3.000001:400;gtid=24bc785e-9d1b-11ee-b9d1-0242ac120002:1-99,"
                + "99ef0000-9d1b-11ee-b9d1-0242ac120009:1-1");
    assertThatThrownBy(() -> divergent.compareTo(oldPrimary))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("divergent");

    MySqlSourcePosition nonGtidA = MySqlSourcePosition.parse("mysql-bin-node1.000001:100");
    MySqlSourcePosition nonGtidB = MySqlSourcePosition.parse("mysql-bin-node2.000001:200");
    assertThatThrownBy(() -> nonGtidA.compareTo(nonGtidB))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("different filename prefixes");
  }

  @Test
  void maintainsComparableTransitivityAndTotalOrderForEqualGtidSetsAcrossPrefixes() {
    MySqlSourcePosition a =
        new MySqlSourcePosition("mysql-bin-node1.000001", 100L, "uuid-a:1-100");
    MySqlSourcePosition b =
        new MySqlSourcePosition("mysql-bin-node2.000001", 50L, "uuid-a:1-100");
    MySqlSourcePosition c =
        new MySqlSourcePosition("mysql-bin-node1.000001", 200L, "uuid-a:1-100");

    assertThat(a.compareTo(c)).isNegative();
    assertThat(c.compareTo(b)).isNegative();
    assertThat(a.compareTo(b)).isNegative();
    assertThat(b.compareTo(a)).isPositive();
    assertThat(b.compareTo(c)).isPositive();
    assertThat(c.compareTo(a)).isPositive();

    java.util.List<MySqlSourcePosition> sorted = new java.util.ArrayList<>(java.util.List.of(b, c, a));
    sorted.sort(MySqlSourcePosition::compareTo);
    assertThat(sorted).containsExactly(a, c, b);
    assertThat(new java.util.TreeSet<>(java.util.List.of(b, c, a))).containsExactly(a, c, b);
  }

  @Test
  void handlesMaxLongGtidIntervalsWithoutOverflowAndRejectsMalformedGtidSets() {
    MySqlSourcePosition maxFull =
        new MySqlSourcePosition(
            "mysql-bin.000001", 100L, "uuid-a:1-" + Long.MAX_VALUE + ":" + Long.MAX_VALUE);
    MySqlSourcePosition maxSingle =
        new MySqlSourcePosition("mysql-bin.000002", 50L, "uuid-a:" + Long.MAX_VALUE);
    assertThat(maxFull.compareTo(maxSingle)).isPositive();
    assertThat(maxSingle.compareTo(maxFull)).isNegative();

    MySqlSourcePosition baseline =
        new MySqlSourcePosition("mysql-bin.000001", 100L, "uuid-a:1-5");
    for (String malformed :
        java.util.List.of(
            ",",
            "uuid-a:1-5,",
            "uuid-a:1-5,,uuid-a:6",
            "uuid-a:tag1:1-5:tag2",
            "uuid-a:tag1:tag2:1-5",
            "uuid-a:1-5:")) {
      MySqlSourcePosition bad = new MySqlSourcePosition("mysql-bin.000001", 100L, malformed);
      assertThatThrownBy(() -> bad.compareTo(baseline))
          .as("malformed GTID set: %s", malformed)
          .isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  void failsClosedWhenComparingGtidPositionWithNonGtidPosition() {
    MySqlSourcePosition a =
        new MySqlSourcePosition("mysql-bin.000003", 100L, "11111111-1111-1111-1111-111111111111:1-5");
    MySqlSourcePosition c =
        new MySqlSourcePosition(
            "mysql-bin.000001", 100L, "11111111-1111-1111-1111-111111111111:1-10");
    MySqlSourcePosition b = new MySqlSourcePosition("mysql-bin.000002", 100L, null);

    assertThat(a.compareTo(c)).isNegative();
    assertThatThrownBy(() -> c.compareTo(b))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("GTID");
    assertThatThrownBy(() -> b.compareTo(a))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("GTID");
  }

  @Test
  void rejectsNegativeIntervalTokensAndInvalidMysql84GtidTagSyntax() {
    MySqlSourcePosition baseline =
        new MySqlSourcePosition(
            "mysql-bin.000001", 100L, "11111111-1111-1111-1111-111111111111:1-3");
    for (String malformed :
        java.util.List.of(
            "11111111-1111-1111-1111-111111111111:-5:1-3",
            "11111111-1111-1111-1111-111111111111:bad-tag:1-3",
            "11111111-1111-1111-1111-111111111111:" + "a".repeat(33) + ":1-3")) {
      MySqlSourcePosition bad = new MySqlSourcePosition("mysql-bin.000001", 100L, malformed);
      assertThatThrownBy(() -> bad.compareTo(baseline))
          .as("malformed GTID tag or negative interval: %s", malformed)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Malformed");
    }

    // Valid 32-char tag starting with underscore must still be accepted.
    MySqlSourcePosition validTag =
        new MySqlSourcePosition(
            "mysql-bin.000001",
            100L,
            "11111111-1111-1111-1111-111111111111:_" + "t".repeat(31) + ":1-3");
    MySqlSourcePosition validTagNext =
        new MySqlSourcePosition(
            "mysql-bin.000001",
            100L,
            "11111111-1111-1111-1111-111111111111:_" + "t".repeat(31) + ":1-4");
    assertThat(validTag.compareTo(validTagNext)).isNegative();
  }
}
