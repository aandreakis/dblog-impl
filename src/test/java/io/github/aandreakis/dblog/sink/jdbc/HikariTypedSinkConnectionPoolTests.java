package io.github.aandreakis.dblog.sink.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HikariTypedSinkConnectionPoolTests {
  @TempDir Path tempDir;

  @Test
  void keepsTypedSinkH2DatabaseAvailableAcrossBorrowedConnections() throws Exception {
    String jdbcUrl = JdbcTypedChangeEventSink.h2JdbcUrl(tempDir.resolve("typed-sink-pool-test"));
    try (HikariTypedSinkConnectionPool pool =
        new HikariTypedSinkConnectionPool("org.h2.Driver", jdbcUrl, "typed-sink-pool")) {
      try (Connection first = pool.open(); Statement statement = first.createStatement()) {
        statement.execute("CREATE TABLE sample (id INT PRIMARY KEY, name VARCHAR(32))");
        statement.execute("INSERT INTO sample (id, name) VALUES (1, 'one')");
      }

      try (Connection second = pool.open();
          Statement statement = second.createStatement();
          var resultSet = statement.executeQuery("SELECT COUNT(*) FROM sample")) {
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getInt(1)).isEqualTo(1);
      }
    }
  }
}
