package io.github.aandreakis.dblog.adapter.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.aandreakis.dblog.adapter.api.TableNamingPolicy;
import io.github.aandreakis.dblog.core.schema.NeutralColumnType;
import org.junit.jupiter.api.Test;

class MySqlDialectTests {
  @Test
  void mapsRepresentativeMysqlTypesToNeutralColumnTypes() {
    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(1)"))
        .isEqualTo(NeutralColumnType.BOOLEAN);
    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(2)"))
        .isEqualTo(NeutralColumnType.INTEGER);
    assertThat(MySqlDialect.INSTANCE.neutralType("set", "set('a','b')"))
        .isEqualTo(NeutralColumnType.ENUM_STRING);
    assertThat(MySqlDialect.INSTANCE.neutralType("json", "json"))
        .isEqualTo(NeutralColumnType.JSON);
    assertThat(MySqlDialect.INSTANCE.neutralType("geometry", "geometry"))
        .isEqualTo(NeutralColumnType.UNSUPPORTED);
  }

  @Test
  void canonicalizesRepresentativeMysqlSourceTypes() {
    assertThat(MySqlDialect.INSTANCE.canonicalSourceType("integer", "INTEGER unsigned zerofill"))
        .isEqualTo("int unsigned zerofill");
    assertThat(MySqlDialect.INSTANCE.canonicalSourceType("bigint", "bigint unsigned"))
        .isEqualTo("bigint unsigned");
    assertThat(MySqlDialect.INSTANCE.canonicalSourceType("varchar", ""))
        .isEqualTo("varchar");
  }

  @Test
  void publishesTwoPartDatabaseTableNamingPolicy() {
    assertThat(MySqlDialect.INSTANCE.tableNamingPolicy())
        .isEqualTo(TableNamingPolicy.TWO_PART_DATABASE_TABLE);
    assertThat(MySqlDialect.INSTANCE.requiredTableNameParts()).isEqualTo(2);
  }

  @Test
  void doesNotMisclassifyMultiDigitBitOrTinyintWidthsAsBoolean() {
    assertThat(MySqlDialect.INSTANCE.neutralType("bit", "bit(1)"))
        .isEqualTo(NeutralColumnType.BOOLEAN);
    for (int width : new int[] {2, 8, 10, 11, 16, 19, 32, 64}) {
      assertThat(MySqlDialect.INSTANCE.neutralType("bit", "bit(" + width + ")"))
          .as("bit(%d)", width)
          .isEqualTo(NeutralColumnType.BINARY);
    }
    assertThat(MySqlDialect.INSTANCE.neutralType("bit", "BIT( 1 )"))
        .isEqualTo(NeutralColumnType.BOOLEAN);
    assertThat(MySqlDialect.INSTANCE.neutralType("bit", "bit"))
        .isEqualTo(NeutralColumnType.BINARY);

    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(1)"))
        .isEqualTo(NeutralColumnType.BOOLEAN);
    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(1) unsigned"))
        .isEqualTo(NeutralColumnType.INTEGER);
    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(1) zerofill"))
        .isEqualTo(NeutralColumnType.INTEGER);
    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(1) unsigned zerofill"))
        .isEqualTo(NeutralColumnType.INTEGER);
    for (int width : new int[] {2, 4, 10, 11, 16, 19}) {
      assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(" + width + ")"))
          .as("tinyint(%d)", width)
          .isEqualTo(NeutralColumnType.INTEGER);
      assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint(" + width + ") unsigned"))
          .as("tinyint(%d) unsigned", width)
          .isEqualTo(NeutralColumnType.INTEGER);
    }
    assertThat(MySqlDialect.INSTANCE.neutralType("tinyint", "tinyint"))
        .isEqualTo(NeutralColumnType.INTEGER);
  }

  @Test
  void preservesEnumAndSetMemberLabelCasingInCanonicalSourceType() {
    assertThat(MySqlDialect.INSTANCE.canonicalSourceType("enum", "ENUM('OPEN','Closed','it''s')"))
        .isEqualTo("enum('OPEN','Closed','it''s')");
    assertThat(MySqlDialect.INSTANCE.canonicalSourceType("enum", "ENUM('a,b','it''s','C')"))
        .isEqualTo("enum('a,b','it''s','C')");
    assertThat(MySqlDialect.INSTANCE.canonicalSourceType("set", "SET('ReadOnly','Admin')"))
        .isEqualTo("set('ReadOnly','Admin')");
    assertThat(MySqlDialect.INSTANCE.canonicalSourceType("enum", ""))
        .isEqualTo("enum");
  }

  @Test
  void parsesDeclaredTypeWidthAndRejectsMalformedOrEmptyInputs() {
    assertThat(MySqlDialect.declaredTypeWidth("int(11) zerofill", "int")).hasValue(11);
    assertThat(MySqlDialect.bitWidth("bit(16)")).hasValue(16);
    assertThat(MySqlDialect.bitWidth("bit()")).isEmpty();
    assertThat(MySqlDialect.bitWidth("bit(abc)")).isEmpty();
    assertThat(MySqlDialect.bitWidth("bit(1)extra")).isEmpty();
    assertThat(MySqlDialect.bitWidth(null)).isEmpty();
    assertThat(MySqlDialect.bitWidth("")).isEmpty();
  }
}
