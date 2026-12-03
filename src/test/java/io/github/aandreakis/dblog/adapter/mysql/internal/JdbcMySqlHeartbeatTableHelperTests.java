package io.github.aandreakis.dblog.adapter.mysql.internal;

import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Test;

class JdbcMySqlHeartbeatTableHelperTests {
  @Test
  void ensureHeartbeatTableSkipsCreateDdlWhenDatabaseAndTableAlreadyExist() throws Exception {
    Connection connection = mock(Connection.class);
    Statement ddlStatement = mock(Statement.class);
    PreparedStatement schemaCheck = mock(PreparedStatement.class);
    ResultSet schemaRs = mock(ResultSet.class);
    PreparedStatement tableCheck = mock(PreparedStatement.class);
    ResultSet tableRs = mock(ResultSet.class);
    PreparedStatement upsertStatement = mock(PreparedStatement.class);

    when(connection.createStatement()).thenReturn(ddlStatement);
    when(connection.prepareStatement(contains("information_schema.schemata")))
        .thenReturn(schemaCheck);
    when(schemaCheck.executeQuery()).thenReturn(schemaRs);
    when(schemaRs.next()).thenReturn(true);
    when(schemaRs.getLong(1)).thenReturn(1L);

    when(connection.prepareStatement(contains("information_schema.tables")))
        .thenReturn(tableCheck);
    when(tableCheck.executeQuery()).thenReturn(tableRs);
    when(tableRs.next()).thenReturn(true);
    when(tableRs.getLong(1)).thenReturn(1L);

    when(connection.prepareStatement(contains("INSERT INTO"))).thenReturn(upsertStatement);

    new JdbcMySqlHeartbeatTableHelper().ensureHeartbeatTable(connection);

    verify(schemaCheck).executeQuery();
    verify(tableCheck).executeQuery();
    verify(ddlStatement, never()).execute(contains("CREATE DATABASE"));
    verify(ddlStatement, never()).execute(contains("CREATE TABLE"));
    verify(upsertStatement).executeUpdate();
  }

  @Test
  void ensureHeartbeatTableExecutesCreateDdlWhenDatabaseAndTableDoNotExist() throws Exception {
    Connection connection = mock(Connection.class);
    Statement ddlStatement = mock(Statement.class);
    PreparedStatement schemaCheck = mock(PreparedStatement.class);
    ResultSet schemaRs = mock(ResultSet.class);
    PreparedStatement tableCheck = mock(PreparedStatement.class);
    ResultSet tableRs = mock(ResultSet.class);
    PreparedStatement upsertStatement = mock(PreparedStatement.class);

    when(connection.createStatement()).thenReturn(ddlStatement);
    when(connection.prepareStatement(contains("information_schema.schemata")))
        .thenReturn(schemaCheck);
    when(schemaCheck.executeQuery()).thenReturn(schemaRs);
    when(schemaRs.next()).thenReturn(true);
    when(schemaRs.getLong(1)).thenReturn(0L);

    when(connection.prepareStatement(contains("information_schema.tables")))
        .thenReturn(tableCheck);
    when(tableCheck.executeQuery()).thenReturn(tableRs);
    when(tableRs.next()).thenReturn(true);
    when(tableRs.getLong(1)).thenReturn(0L);

    when(connection.prepareStatement(contains("INSERT INTO"))).thenReturn(upsertStatement);

    new JdbcMySqlHeartbeatTableHelper().ensureHeartbeatTable(connection);

    verify(ddlStatement).execute(contains("CREATE DATABASE IF NOT EXISTS `dblog_meta`"));
    verify(ddlStatement).execute(contains("CREATE TABLE IF NOT EXISTS `dblog_meta`.`heartbeats`"));
    verify(upsertStatement).executeUpdate();
  }

  @Test
  void writeHeartbeatIfDueUsesExplicitUtcCalendarForTimestampReadAndWrite() throws Exception {
    Connection connection = mock(Connection.class);
    PreparedStatement selectStmt = mock(PreparedStatement.class);
    ResultSet selectRs = mock(ResultSet.class);
    PreparedStatement updateStmt = mock(PreparedStatement.class);

    java.time.Instant priorBeat = java.time.Instant.parse("2026-04-17T00:00:00Z");
    java.time.Instant currentBeat = java.time.Instant.parse("2026-04-17T00:00:10Z");

    when(connection.prepareStatement(contains("SELECT"))).thenReturn(selectStmt);
    when(selectStmt.executeQuery()).thenReturn(selectRs);
    when(selectRs.next()).thenReturn(true);
    when(selectRs.getString(1)).thenReturn("run-1");
    when(selectRs.getTimestamp(
            org.mockito.ArgumentMatchers.eq(2),
            org.mockito.ArgumentMatchers.argThat(
                cal -> cal != null && "UTC".equals(cal.getTimeZone().getID()))))
        .thenReturn(java.sql.Timestamp.from(priorBeat));

    when(connection.prepareStatement(contains("UPDATE"))).thenReturn(updateStmt);
    when(updateStmt.executeUpdate()).thenReturn(1);

    boolean written =
        new JdbcMySqlHeartbeatTableHelper()
            .writeHeartbeatIfDue(
                connection,
                "run-1",
                "mysql-binlog",
                currentBeat,
                java.time.Duration.ofSeconds(5));

    org.assertj.core.api.Assertions.assertThat(written).isTrue();
    verify(selectRs)
        .getTimestamp(
            org.mockito.ArgumentMatchers.eq(2),
            org.mockito.ArgumentMatchers.argThat(
                cal -> cal != null && "UTC".equals(cal.getTimeZone().getID())));
    verify(selectRs, never()).getTimestamp(2);
    verify(updateStmt)
        .setTimestamp(
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.eq(java.sql.Timestamp.from(currentBeat)),
            org.mockito.ArgumentMatchers.argThat(
                cal -> cal != null && "UTC".equals(cal.getTimeZone().getID())));
    verify(updateStmt, never())
        .setTimestamp(
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.any(java.sql.Timestamp.class));
  }
}
