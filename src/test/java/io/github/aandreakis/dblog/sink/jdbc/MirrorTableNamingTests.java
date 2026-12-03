package io.github.aandreakis.dblog.sink.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.core.model.TableId;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class MirrorTableNamingTests {
  @Test
  void distinguishesCaseSeparatorAndPunctuationVariantsWithoutCollision() {
    List<TableId> distinctTables =
        List.of(
            new TableId("appdb", "public", "Users"),
            new TableId("appdb", "public", "users"),
            new TableId("appdb", "a_b", "c"),
            new TableId("appdb", "a", "b_c"),
            new TableId("appdb", "public", "a-b"),
            new TableId("appdb", "public", "a_b"),
            new TableId("a.b", "c", "d"),
            new TableId("a", "b.c", "d"));

    Set<String> derivedNames = new LinkedHashSet<>();
    for (TableId tableId : distinctTables) {
      String mirrorName = MirrorTableNaming.deriveMirrorTableName(tableId);
      assertThat(mirrorName)
          .as("mirror name for %s", tableId)
          .startsWith("MIRROR_")
          .hasSizeLessThanOrEqualTo(63);
      assertThat(mirrorName).matches("[A-Z0-9_]+");
      assertThat(derivedNames.add(mirrorName))
          .as("collision for %s -> %s", tableId, mirrorName)
          .isTrue();
    }
    assertThat(derivedNames).hasSize(distinctTables.size());
  }

  @Test
  void keepsLongTableNamesWithinLimitAndCollisionFree() {
    String longBase = "very_long_table_name_segment_repeated_for_identifier_truncation_boundary_test";
    TableId first = new TableId("production_database", "analytics_schema", longBase + "_one");
    TableId second = new TableId("production_database", "analytics_schema", longBase + "_two");

    String firstMirror = MirrorTableNaming.deriveMirrorTableName(first);
    String secondMirror = MirrorTableNaming.deriveMirrorTableName(second);

    assertThat(firstMirror).startsWith("MIRROR_").hasSizeLessThanOrEqualTo(63);
    assertThat(secondMirror).startsWith("MIRROR_").hasSizeLessThanOrEqualTo(63);
    assertThat(firstMirror).isNotEqualTo(secondMirror);
  }

  @Test
  void handlesSymbolOnlyIdentifiersCleanly() {
    TableId symbolsA = new TableId("db", "s", "---");
    TableId symbolsB = new TableId("db", "s", "+++");

    String nameA = MirrorTableNaming.deriveMirrorTableName(symbolsA);
    String nameB = MirrorTableNaming.deriveMirrorTableName(symbolsB);

    assertThat(nameA).startsWith("MIRROR_").hasSizeLessThanOrEqualTo(63).matches("[A-Z0-9_]+");
    assertThat(nameB).startsWith("MIRROR_").hasSizeLessThanOrEqualTo(63).matches("[A-Z0-9_]+");
    assertThat(nameA).isNotEqualTo(nameB);
  }
}
