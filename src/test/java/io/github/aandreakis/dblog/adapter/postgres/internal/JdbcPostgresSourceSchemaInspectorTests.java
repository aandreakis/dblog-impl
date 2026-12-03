package io.github.aandreakis.dblog.adapter.postgres.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.aandreakis.dblog.core.model.TableId;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class JdbcPostgresSourceSchemaInspectorTests {
  @Test
  void preservesCompositePrimaryKeyOrderFromPrimaryKeyOrdinal() throws Exception {
    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.next()).thenReturn(true, true, true, false);
    when(resultSet.getString("column_name")).thenReturn("b_id", "a_id", "name");
    when(resultSet.getString("source_type")).thenReturn("bigint", "bigint", "text");
    when(resultSet.getString("type_name")).thenReturn("int8", "int8", "text");
    when(resultSet.getString("type_kind")).thenReturn("b", "b", "b");
    when(resultSet.getInt("primary_key_ordinal")).thenReturn(2, 1, 0);
    when(resultSet.getBoolean("nullable")).thenReturn(false, false, true);

    JdbcPostgresSourceSchemaInspector inspector = new JdbcPostgresSourceSchemaInspector();

    var schema =
        inspector.readTableSchema(
            connectionReturning(resultSet), new TableId("appdb", "public", "widgets"));

    assertThat(schema).isNotNull();
    assertThat(schema.primaryKeyColumns()).containsExactly("a_id", "b_id");
    assertThat(schema.primaryKeyDefinitions())
        .extracting(io.github.aandreakis.dblog.core.schema.ColumnDefinition::primaryKeyOrdinal)
        .containsExactly(1, 2);
  }

  @Test
  void mapsEnumColumnsToEnumStringNeutralType() throws Exception {
    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getString("column_name")).thenReturn("id", "status");
    when(resultSet.getString("source_type")).thenReturn("bigint", "widget_status");
    when(resultSet.getString("type_name")).thenReturn("int8", "widget_status");
    when(resultSet.getString("type_kind")).thenReturn("b", "e");
    when(resultSet.getInt("primary_key_ordinal")).thenReturn(1, 0);
    when(resultSet.getBoolean("nullable")).thenReturn(false, true);

    JdbcPostgresSourceSchemaInspector inspector = new JdbcPostgresSourceSchemaInspector();

    var schema =
        inspector.readTableSchema(
            connectionReturning(resultSet), new TableId("appdb", "public", "widgets"));

    assertThat(schema).isNotNull();
    assertThat(schema.columns().get(1).neutralType())
        .isEqualTo(io.github.aandreakis.dblog.core.schema.NeutralColumnType.ENUM_STRING);
  }

  @Test
  void stampsTheObservedRefreshTimeWhenReadingTableSchema() throws Exception {
    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getString("column_name")).thenReturn("id", "name");
    when(resultSet.getString("source_type")).thenReturn("bigint", "text");
    when(resultSet.getString("type_name")).thenReturn("int8", "text");
    when(resultSet.getString("type_kind")).thenReturn("b", "b");
    when(resultSet.getInt("primary_key_ordinal")).thenReturn(1, 0);
    when(resultSet.getBoolean("nullable")).thenReturn(false, true);
    JdbcPostgresSourceSchemaInspector inspector = new JdbcPostgresSourceSchemaInspector();

    var schema =
        inspector.readTableSchema(
            connectionReturning(resultSet), new TableId("appdb", "public", "widgets"));

    assertThat(schema).isNotNull();
    assertThat(schema.refreshedAt()).isNotEqualTo(Instant.EPOCH);
  }

  @Test
  void rejectsTimetzPrimaryKeysBeforeLiveCaptureCanStart() throws Exception {
    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.next()).thenReturn(true, true, false);
    when(resultSet.getString("column_name")).thenReturn("observed_at", "name");
    when(resultSet.getString("source_type")).thenReturn("time with time zone", "text");
    when(resultSet.getString("type_name")).thenReturn("timetz", "text");
    when(resultSet.getString("type_kind")).thenReturn("b", "b");
    when(resultSet.getInt("primary_key_ordinal")).thenReturn(1, 0);
    when(resultSet.getBoolean("nullable")).thenReturn(false, true);

    JdbcPostgresSourceSchemaInspector inspector = new JdbcPostgresSourceSchemaInspector();

    assertThatThrownBy(
            () ->
                inspector.readTableSchema(
                    connectionReturning(resultSet),
                    new TableId("appdb", "public", "timed_widgets")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("TIMETZ primary key")
        .hasMessageContaining("public.timed_widgets");
  }

  @Test
  void capturedTableColumnsSqlReadsPrimaryKeyOrdinalsFromPgIndexForSelectOnlyRoles() {
    String sql = PostgresSql.capturedTableColumnsSql();

    assertThat(sql)
        .contains("pg_catalog.pg_index")
        .contains("indisprimary")
        .contains("indnkeyatts")
        .doesNotContain("information_schema.table_constraints")
        .doesNotContain("information_schema.key_column_usage");
  }

  @Test
  void capturedTableColumnsSqlProjectsGeneratedColumnFlagForInspectorEnforcement() {
    String sql = PostgresSql.capturedTableColumnsSql();

    assertThat(sql)
        .contains("a.attnum > 0")
        .contains("NOT a.attisdropped")
        .contains("a.attgenerated <> '' AS generated_column")
        .doesNotContain("a.attgenerated = ''");
  }

  @Test
  void rejectsGeneratedColumnInsideCompositePrimaryKeyWhileSkippingNonPrimaryKeyGeneratedColumns()
      throws Exception {
    ResultSet pkGeneratedResultSet = mock(ResultSet.class);
    when(pkGeneratedResultSet.next()).thenReturn(true, true, true, false);
    when(pkGeneratedResultSet.getString("column_name"))
        .thenReturn("tenant", "generated_id", "label");
    when(pkGeneratedResultSet.getString("source_type")).thenReturn("bigint", "bigint", "text");
    when(pkGeneratedResultSet.getString("type_name")).thenReturn("int8", "int8", "text");
    when(pkGeneratedResultSet.getString("type_kind")).thenReturn("b", "b", "b");
    when(pkGeneratedResultSet.getInt("primary_key_ordinal")).thenReturn(1, 2, 0);
    when(pkGeneratedResultSet.getBoolean("nullable")).thenReturn(false, false, true);
    when(pkGeneratedResultSet.getBoolean("generated_column")).thenReturn(false, true, false);

    JdbcPostgresSourceSchemaInspector inspector = new JdbcPostgresSourceSchemaInspector();

    assertThatThrownBy(
            () ->
                inspector.readTableSchema(
                    connectionReturning(pkGeneratedResultSet),
                    new TableId("appdb", "public", "composite_gen")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("generated")
        .hasMessageContaining("generated_id")
        .hasMessageContaining("primary key");

    ResultSet nonPkGeneratedResultSet = mock(ResultSet.class);
    when(nonPkGeneratedResultSet.next()).thenReturn(true, true, true, false);
    when(nonPkGeneratedResultSet.getString("column_name"))
        .thenReturn("id", "computed_total", "label");
    when(nonPkGeneratedResultSet.getString("source_type")).thenReturn("bigint", "bigint", "text");
    when(nonPkGeneratedResultSet.getString("type_name")).thenReturn("int8", "int8", "text");
    when(nonPkGeneratedResultSet.getString("type_kind")).thenReturn("b", "b", "b");
    when(nonPkGeneratedResultSet.getInt("primary_key_ordinal")).thenReturn(1, 0, 0);
    when(nonPkGeneratedResultSet.getBoolean("nullable")).thenReturn(false, true, true);
    when(nonPkGeneratedResultSet.getBoolean("generated_column")).thenReturn(false, true, false);

    var schema =
        inspector.readTableSchema(
            connectionReturning(nonPkGeneratedResultSet),
            new TableId("appdb", "public", "non_pk_gen"));
    assertThat(schema).isNotNull();
    assertThat(schema.columns())
        .extracting(io.github.aandreakis.dblog.core.schema.ColumnDefinition::name)
        .containsExactly("id", "label");
    assertThat(schema.primaryKeyColumns()).containsExactly("id");
  }

  @Test
  void rejectsRealPrimaryKeyColumnsButKeepsDoublePrecisionKeysAndNonKeyRealColumns()
      throws Exception {
    ResultSet realKeyResultSet = mock(ResultSet.class);
    when(realKeyResultSet.next()).thenReturn(true, true, false);
    when(realKeyResultSet.getString("column_name")).thenReturn("score", "name");
    when(realKeyResultSet.getString("source_type")).thenReturn("real", "text");
    when(realKeyResultSet.getString("type_name")).thenReturn("float4", "text");
    when(realKeyResultSet.getString("type_kind")).thenReturn("b", "b");
    when(realKeyResultSet.getInt("primary_key_ordinal")).thenReturn(1, 0);
    when(realKeyResultSet.getBoolean("nullable")).thenReturn(false, true);

    JdbcPostgresSourceSchemaInspector inspector = new JdbcPostgresSourceSchemaInspector();

    assertThatThrownBy(
            () ->
                inspector.readTableSchema(
                    connectionReturning(realKeyResultSet),
                    new TableId("appdb", "public", "scores")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("public.scores")
        .hasMessageContaining("'score'")
        .hasMessageContaining("(real)")
        .hasMessageContaining("primary key")
        .hasMessageContaining("double precision, numeric or an integer type");

    ResultSet allowedResultSet = mock(ResultSet.class);
    when(allowedResultSet.next()).thenReturn(true, true, false);
    when(allowedResultSet.getString("column_name")).thenReturn("ratio", "weight");
    when(allowedResultSet.getString("source_type")).thenReturn("double precision", "real");
    when(allowedResultSet.getString("type_name")).thenReturn("float8", "float4");
    when(allowedResultSet.getString("type_kind")).thenReturn("b", "b");
    when(allowedResultSet.getInt("primary_key_ordinal")).thenReturn(1, 0);
    when(allowedResultSet.getBoolean("nullable")).thenReturn(false, true);

    var schema =
        inspector.readTableSchema(
            connectionReturning(allowedResultSet), new TableId("appdb", "public", "ratios"));
    assertThat(schema).isNotNull();
    assertThat(schema.primaryKeyColumns()).containsExactly("ratio");
  }

  private static Connection connectionReturning(ResultSet resultSet) throws Exception {
    PreparedStatement statement = mock(PreparedStatement.class);
    when(statement.executeQuery()).thenReturn(resultSet);

    Connection connection = mock(Connection.class);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    return connection;
  }
}
