package io.github.aandreakis.dblog.adapter.mysql.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.core.model.TableId;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class JdbcMySqlSourceSchemaInspectorTests {
  @Test
  void canonicalizesIntegerDisplayWidthsWhenReadingTableSchema() throws Exception {
    ResultSet resultSet =
        sequentialResultSet(
            new Object[][] {
              {"id", "bigint", "bigint(20)", "NO", 1},
              {"name", "varchar", "varchar(255)", "YES", 0}
            });
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();

    var schema =
        inspector.readTableSchema(
            connectionReturning(resultSet), new TableId("mysql-source", "appdb", "widgets"));

    assertThat(schema).isNotNull();
    assertThat(schema.primaryKeyDefinition().sourceType()).isEqualTo("bigint");
    assertThat(schema.columns().get(1).sourceType()).isEqualTo("varchar(255)");
  }

  @Test
  void stampsTheObservedRefreshTimeWhenReadingTableSchema() throws Exception {
    ResultSet resultSet =
        sequentialResultSet(
            new Object[][] {
              {"id", "bigint", "bigint(20)", "NO", 1},
              {"name", "varchar", "varchar(255)", "YES", 0}
            });
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();

    var schema =
        inspector.readTableSchema(
            connectionReturning(resultSet), new TableId("mysql-source", "appdb", "widgets"));

    assertThat(schema).isNotNull();
    assertThat(schema.refreshedAt()).isNotEqualTo(Instant.EPOCH);
  }

  @Test
  void preservesMeaningfulIntegerModifiersAndCompositePrimaryKeyOrder() throws Exception {
    ResultSet resultSet =
        sequentialResultSet(
            new Object[][] {
              {"b_id", "bigint", "bigint(20) unsigned", "NO", 2},
              {"a_id", "bigint", "bigint(20)", "NO", 1},
              {"name", "varchar", "varchar(255)", "YES", 0}
            });
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();

    var schema =
        inspector.readTableSchema(
            connectionReturning(resultSet), new TableId("mysql-source", "appdb", "widgets"));

    assertThat(schema).isNotNull();
    assertThat(schema.columns().getFirst().sourceType()).isEqualTo("bigint unsigned");
    assertThat(schema.primaryKeyColumns()).containsExactly("a_id", "b_id");
  }

  @Test
  void inspectsCapturedSchemasWithUppercaseDatabaseNameWithoutLowercasing() throws Exception {
    ResultSet resultSet =
        sequentialResultSet(
            new Object[][] {
              {"id", "bigint", "bigint(20)", "NO", 1},
              {"name", "varchar", "varchar(255)", "YES", 0}
            });
    PreparedStatement statement = mock(PreparedStatement.class);
    when(statement.executeQuery()).thenReturn(resultSet);
    Connection connection = mock(Connection.class);
    when(connection.prepareStatement(anyString())).thenReturn(statement);

    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();

    var schemas =
        inspector.inspectCapturedSchemas(
            connection, "mysql-source", "AppDB", List.of("AppDB.Widgets"));

    assertThat(schemas).hasSize(1);
    assertThat(schemas.getFirst().tableId())
        .isEqualTo(new TableId("mysql-source", "AppDB", "Widgets"));
    verify(statement).setString(1, "AppDB");
    verify(statement).setString(2, "Widgets");
  }

  @Test
  void rejectsConfiguredTableBelongingToDifferentDatabaseWithMixedCase() throws Exception {
    Connection connection = mock(Connection.class);
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();

    assertThatThrownBy(
            () ->
                inspector.inspectCapturedSchemas(
                    connection, "mysql-source", "AppDB", List.of("OtherDB.Widgets")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not belong to runtime database AppDB");
  }

  @Test
  void enforcesExactDatabaseCaseWhenLowerCaseTableNamesIsZeroAndAllowsCaseMismatchWhenNonZero()
      throws Exception {
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();
    Connection unusedConnection = mock(Connection.class);

    // Default 4-arg overload and explicit lower_case_table_names=0 must fail closed on case mismatch.
    assertThatThrownBy(
            () ->
                inspector.inspectCapturedSchemas(
                    unusedConnection, "mysql-source", "App", List.of("app.orders")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not belong to runtime database App");

    // lower_case_table_names=1 and 2 allow case-insensitive database matching.
    for (int mode : new int[] {1, 2}) {
      ResultSet resultSet =
          sequentialResultSet(
              new Object[][] {
                {"id", "bigint", "bigint(20)", "NO", 1},
                {"name", "varchar", "varchar(255)", "YES", 0}
              });
      PreparedStatement statement = mock(PreparedStatement.class);
      when(statement.executeQuery()).thenReturn(resultSet);
      Connection connection = mock(Connection.class);
      when(connection.prepareStatement(anyString())).thenReturn(statement);

      var schemas =
          inspector.inspectCapturedSchemas(
              connection, "mysql-source", "App", List.of("app.orders"), mode);
      assertThat(schemas).hasSize(1);
      assertThat(schemas.getFirst().tableId())
          .isEqualTo(new TableId("mysql-source", "App", "orders"));
      verify(statement).setString(1, "App");
      verify(statement).setString(2, "orders");
    }

    // Explicit lower_case_table_names=0 must reject case mismatch.
    assertThatThrownBy(
            () ->
                inspector.inspectCapturedSchemas(
                    unusedConnection, "mysql-source", "App", List.of("app.orders"), 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("lower_case_table_names=0");
  }

  @Test
  void rejectsSinglePrecisionFloatPrimaryKeyColumns() throws Exception {
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();
    for (String columnType : new String[] {"float", "float unsigned", "float(7,3)"}) {
      ResultSet resultSet =
          sequentialResultSet(
              new Object[][] {
                {"tenant", "bigint", "bigint(20)", "NO", 1},
                {"score", "float", columnType, "NO", 2},
                {"name", "varchar", "varchar(255)", "YES", 0}
              });

      assertThatThrownBy(
              () ->
                  inspector.readTableSchema(
                      connectionReturning(resultSet),
                      new TableId("mysql-source", "appdb", "scores")))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("appdb.scores")
          .hasMessageContaining("'score'")
          .hasMessageContaining(columnType)
          .hasMessageContaining("primary key")
          .hasMessageContaining("DOUBLE, DECIMAL or an integer type");
    }
  }

  @Test
  void rejectsTinyIntOneAndBooleanPrimaryKeyColumnsThatMapToBoolean() throws Exception {
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();
    // BOOL/BOOLEAN are reported by information_schema as tinyint / tinyint(1).
    for (String[] type : new String[][] {{"tinyint", "tinyint(1)"}, {"boolean", "boolean"}}) {
      ResultSet resultSet =
          sequentialResultSet(
              new Object[][] {
                {"flag_id", type[0], type[1], "NO", 1},
                {"name", "varchar", "varchar(255)", "YES", 0}
              });

      assertThatThrownBy(
              () ->
                  inspector.readTableSchema(
                      connectionReturning(resultSet),
                      new TableId("mysql-source", "appdb", "flags")))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("appdb.flags")
          .hasMessageContaining("'flag_id'")
          .hasMessageContaining(type[1])
          .hasMessageContaining("BOOLEAN")
          .hasMessageContaining("TINYINT UNSIGNED");
    }
  }

  @Test
  void keepsDoubleKeysWiderTinyIntKeysAndNonKeyTinyIntOneAndFloatColumns() throws Exception {
    ResultSet resultSet =
        sequentialResultSet(
            new Object[][] {
              {"ratio", "double", "double", "NO", 1},
              {"small_id", "tinyint", "tinyint(4)", "NO", 2},
              {"unsigned_flag_id", "tinyint", "tinyint(1) unsigned", "NO", 3},
              {"active", "tinyint", "tinyint(1)", "YES", 0},
              {"weight", "float", "float", "YES", 0}
            });
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();

    var schema =
        inspector.readTableSchema(
            connectionReturning(resultSet), new TableId("mysql-source", "appdb", "mixed"));

    assertThat(schema).isNotNull();
    assertThat(schema.primaryKeyColumns())
        .containsExactly("ratio", "small_id", "unsigned_flag_id");
    assertThat(schema.columns().get(3).neutralType())
        .isEqualTo(io.github.aandreakis.dblog.core.schema.NeutralColumnType.BOOLEAN);
  }

  @Test
  void capturedSchemaInspectionRejectsUnsupportedPrimaryKeyTypes() throws Exception {
    ResultSet resultSet =
        sequentialResultSet(
            new Object[][] {
              {"id", "float", "float", "NO", 1},
              {"name", "varchar", "varchar(255)", "YES", 0}
            });
    JdbcMySqlSourceSchemaInspector inspector = new JdbcMySqlSourceSchemaInspector();

    assertThatThrownBy(
            () ->
                inspector.inspectCapturedSchemas(
                    connectionReturning(resultSet),
                    "mysql-source",
                    "appdb",
                    List.of("appdb.readings")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("appdb.readings")
        .hasMessageContaining("'id'");
  }

  private static Connection connectionReturning(ResultSet resultSet) throws Exception {
    PreparedStatement statement = mock(PreparedStatement.class);
    when(statement.executeQuery()).thenReturn(resultSet);

    Connection connection = mock(Connection.class);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    return connection;
  }

  private static ResultSet sequentialResultSet(Object[][] rows) throws Exception {
    ResultSet resultSet = mock(ResultSet.class);
    Boolean[] nextValues = new Boolean[rows.length + 1];
    for (int index = 0; index < rows.length; index++) {
      nextValues[index] = true;
    }
    nextValues[rows.length] = false;
    when(resultSet.next())
        .thenReturn(nextValues[0], java.util.Arrays.copyOfRange(nextValues, 1, nextValues.length));

    String[] column1 = new String[rows.length];
    String[] column2 = new String[rows.length];
    String[] column3 = new String[rows.length];
    String[] column4 = new String[rows.length];
    Integer[] column5 = new Integer[rows.length];
    for (int index = 0; index < rows.length; index++) {
      column1[index] = (String) rows[index][0];
      column2[index] = (String) rows[index][1];
      column3[index] = (String) rows[index][2];
      column4[index] = (String) rows[index][3];
      column5[index] = (Integer) rows[index][4];
    }

    when(resultSet.getString(1))
        .thenReturn(column1[0], java.util.Arrays.copyOfRange(column1, 1, column1.length));
    when(resultSet.getString(2))
        .thenReturn(column2[0], java.util.Arrays.copyOfRange(column2, 1, column2.length));
    when(resultSet.getString(3))
        .thenReturn(column3[0], java.util.Arrays.copyOfRange(column3, 1, column3.length));
    when(resultSet.getString(4))
        .thenReturn(column4[0], java.util.Arrays.copyOfRange(column4, 1, column4.length));
    when(resultSet.getInt(5))
        .thenReturn(column5[0], java.util.Arrays.copyOfRange(column5, 1, column5.length));
    return resultSet;
  }
}
