package io.github.aandreakis.dblog.adapter.mysql.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class MySqlBinlogMessageTests {
  @Test
  void trustedWriteRowsReusesProvidedRowArrays() {
    Object[] row = new Object[] {1L, "before"};
    List<Object[]> rows = new ArrayList<>();
    rows.add(row);

    MySqlBinlogMessage.WriteRows message =
        MySqlBinlogMessage.trustedWriteRows(
            7L, rows, MySqlSourcePosition.parse("mysql-bin.000001:42"), Instant.EPOCH);

    row[1] = "after";

    assertThat(message.rows()).hasSize(1);
    assertThat(message.rows().getFirst()[1]).isEqualTo("after");
  }

  @Test
  void defensiveRowChangeConstructorStillClonesArrays() {
    Object[] before = new Object[] {1L, "before"};
    Object[] after = new Object[] {1L, "after"};

    MySqlBinlogMessage.RowChange rowChange = new MySqlBinlogMessage.RowChange(before, after);
    before[1] = "mutated-before";
    after[1] = "mutated-after";

    assertThat(rowChange.beforeValues()[1]).isEqualTo("before");
    assertThat(rowChange.afterValues()[1]).isEqualTo("after");
  }

  @Test
  void rowMessagesDefensivelyCloneIncludedColumnsBitSets() {
    java.util.BitSet beforeBits = new java.util.BitSet();
    beforeBits.set(0, 3);
    java.util.BitSet afterBits = new java.util.BitSet();
    afterBits.set(0, 3);
    MySqlSourcePosition pos = MySqlSourcePosition.parse("mysql-bin.000001:42");

    MySqlBinlogMessage.WriteRows write =
        MySqlBinlogMessage.trustedWriteRows(
            7L, List.<Object[]>of(new Object[] {1L, "a", "b"}), afterBits, pos, Instant.EPOCH);
    MySqlBinlogMessage.UpdateRows update =
        MySqlBinlogMessage.trustedUpdateRows(
            7L,
            List.of(new MySqlBinlogMessage.RowChange(new Object[] {1L}, new Object[] {1L})),
            beforeBits,
            afterBits,
            pos,
            Instant.EPOCH);
    MySqlBinlogMessage.DeleteRows delete =
        MySqlBinlogMessage.trustedDeleteRows(
            7L, List.<Object[]>of(new Object[] {1L, "a", "b"}), beforeBits, pos, Instant.EPOCH);

    beforeBits.clear(1);
    afterBits.clear(2);
    write.includedColumns().clear(0);
    update.includedColumnsBeforeUpdate().clear(0);
    update.includedColumns().clear(0);
    delete.includedColumns().clear(0);

    assertThat(write.includedColumns().cardinality()).isEqualTo(3);
    assertThat(update.includedColumnsBeforeUpdate().cardinality()).isEqualTo(3);
    assertThat(update.includedColumns().cardinality()).isEqualTo(3);
    assertThat(delete.includedColumns().cardinality()).isEqualTo(3);
  }
}
