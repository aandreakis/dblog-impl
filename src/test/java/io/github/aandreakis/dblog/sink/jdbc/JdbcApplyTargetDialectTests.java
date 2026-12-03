package io.github.aandreakis.dblog.sink.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.aandreakis.dblog.core.model.TableId;
import java.util.List;
import org.junit.jupiter.api.Test;

class JdbcApplyTargetDialectTests {
  @Test
  void postgresBuildsOnConflictUpsertSqlForNonPrimaryKeyColumns() {
    String sql =
        JdbcApplyTargetDialect.POSTGRES.upsertSql(
            new TableId("sourceA", "public", "orders"),
            List.of("id", "status"),
            List.of("id"),
            List.of("?", "?"));

    assertThat(sql)
        .isEqualTo(
            "INSERT INTO \"public\".\"orders\" (\"id\", \"status\") VALUES (?, ?) "
                + "ON CONFLICT (\"id\") DO UPDATE SET \"status\" = EXCLUDED.\"status\"");
  }

  @Test
  void mysqlBuildsAliasedOnDuplicateKeyUpsertSqlForNonPrimaryKeyColumns() {
    String sql =
        JdbcApplyTargetDialect.MYSQL.upsertSql(
            new TableId("sourceA", "appdb", "orders"),
            List.of("id", "status"),
            List.of("id"),
            List.of("?", "?"));

    assertThat(sql)
        .isEqualTo(
            "INSERT INTO `appdb`.`orders` (`id`, `status`) VALUES (?, ?) AS __dblog_new_row "
                + "ON DUPLICATE KEY UPDATE `status` = __dblog_new_row.`status`");
  }

  @Test
  void mysqlUpsertAvoidsRowAliasCollisionForNewRowAndDefaultAliasTables() {
    String newRowTableSql =
        JdbcApplyTargetDialect.MYSQL.upsertSql(
            new TableId("sourceA", "appdb", "new_row"),
            List.of("id", "status"),
            List.of("id"),
            List.of("?", "?"));
    assertThat(newRowTableSql)
        .isEqualTo(
            "INSERT INTO `appdb`.`new_row` (`id`, `status`) VALUES (?, ?) AS __dblog_new_row "
                + "ON DUPLICATE KEY UPDATE `status` = __dblog_new_row.`status`");

    String collidingAliasTableSql =
        JdbcApplyTargetDialect.MYSQL.upsertSql(
            new TableId("sourceA", "appdb", "__dblog_new_row"),
            List.of("id", "status"),
            List.of("id"),
            List.of("?", "?"));
    assertThat(collidingAliasTableSql)
        .isEqualTo(
            "INSERT INTO `appdb`.`__dblog_new_row` (`id`, `status`) VALUES (?, ?) "
                + "AS __dblog_new_row_alias "
                + "ON DUPLICATE KEY UPDATE `status` = __dblog_new_row_alias.`status`");

    String collidingUpperCaseTableSql =
        JdbcApplyTargetDialect.MYSQL.upsertSql(
            new TableId("sourceA", "appdb", "__DBLOG_NEW_ROW"),
            List.of("id", "status"),
            List.of("id"),
            List.of("?", "?"));
    assertThat(collidingUpperCaseTableSql)
        .isEqualTo(
            "INSERT INTO `appdb`.`__DBLOG_NEW_ROW` (`id`, `status`) VALUES (?, ?) "
                + "AS __dblog_new_row_alias "
                + "ON DUPLICATE KEY UPDATE `status` = __dblog_new_row_alias.`status`");
  }

  @Test
  void postgresDeleteSqlAppliesExplicitValueExpressionsPerPrimaryKeyColumn() {
    String sql =
        JdbcApplyTargetDialect.POSTGRES.deleteSql(
            new TableId("sourceA", "public", "orders"),
            List.of("id", "status"),
            List.of("?", "CAST(? AS \"public\".\"order_status\")"));

    assertThat(sql)
        .isEqualTo(
            "DELETE FROM \"public\".\"orders\" "
                + "WHERE \"id\" = ? AND \"status\" = CAST(? AS \"public\".\"order_status\")");
  }

  @Test
  void deleteSqlRejectsMismatchedValueExpressionsCount() {
    assertThatThrownBy(
            () ->
                JdbcApplyTargetDialect.POSTGRES.deleteSql(
                    new TableId("sourceA", "public", "orders"),
                    List.of("id", "status"),
                    List.of("?")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("same size");
  }
}
