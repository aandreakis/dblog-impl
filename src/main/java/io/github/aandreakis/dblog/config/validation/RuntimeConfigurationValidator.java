package io.github.aandreakis.dblog.config.validation;

import io.github.aandreakis.dblog.config.DbLogProperties;
import io.github.aandreakis.dblog.controlplane.http.ControlPlaneHttpServer;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;
import java.time.Duration;

public final class RuntimeConfigurationValidator
    implements ConstraintValidator<ValidRuntimeConfiguration, DbLogProperties> {
  private static final Duration MAX_POSTGRES_STATUS_INTERVAL =
      Duration.ofMillis(Integer.MAX_VALUE);

  @Override
  public boolean isValid(DbLogProperties properties, ConstraintValidatorContext context) {
    if (properties == null) {
      return true;
    }
    // SpringBootPrimaryRunner defaults omitted (null) boot-mode to RUNTIME; validate the same way.
    DbLogProperties.BootMode effectiveBootMode =
        properties.getBootMode() == null
            ? DbLogProperties.BootMode.RUNTIME
            : properties.getBootMode();
    if (effectiveBootMode != DbLogProperties.BootMode.RUNTIME
        && effectiveBootMode != DbLogProperties.BootMode.STARTUP_CHECK) {
      return true;
    }

    boolean valid = true;
    context.disableDefaultConstraintViolation();

    if (!DbLogPropertiesValidationSupport.hasText(properties.getSource().getAdapter())) {
      valid &=
          violation(
              context,
              "dblog.source.adapter must not be blank when dblog.boot-mode=runtime or startup-check",
              "source",
              "adapter");
    } else if (!DbLogPropertiesValidationSupport.isSupportedAdapter(
        properties.getSource().getAdapter())) {
      valid &=
          violation(
              context,
              "dblog.source.adapter must be one of mysql, postgres, or postgresql when dblog.boot-mode=runtime or startup-check",
              "source",
              "adapter");
    }

    if (!DbLogPropertiesValidationSupport.hasText(properties.getSource().getId())) {
      valid &=
          violation(
              context,
              "dblog.source.id must not be blank when dblog.boot-mode=runtime or startup-check",
              "source",
              "id");
    }

    if (properties.getRuntime().getStatePath() == null) {
      valid &=
          violation(
              context,
              "dblog.runtime.state-path must be configured when dblog.boot-mode=runtime or startup-check",
              "runtime",
              "statePath");
    }

    Duration transactionWaitTimeout = properties.getRuntime().getTransactionWaitTimeout();
    boolean validTransactionWaitTimeout =
        transactionWaitTimeout != null
            && !transactionWaitTimeout.isZero()
            && !transactionWaitTimeout.isNegative();
    if (!validTransactionWaitTimeout) {
      valid &=
          violation(
              context,
              "dblog.runtime.transaction-wait-timeout must be > 0 when dblog.boot-mode=runtime or startup-check",
              "runtime",
              "transactionWaitTimeout");
    }

    Duration maxWindowDuration = properties.getRuntime().getMaxWindowDuration();
    if (maxWindowDuration == null
        || maxWindowDuration.isZero()
        || maxWindowDuration.isNegative()) {
      valid &=
          violation(
              context,
              "dblog.runtime.max-window-duration must be > 0 when dblog.boot-mode=runtime or startup-check",
              "runtime",
              "maxWindowDuration");
    } else if (validTransactionWaitTimeout
        && maxWindowDuration.compareTo(transactionWaitTimeout) < 0) {
      valid &=
          violation(
              context,
              "dblog.runtime.max-window-duration must be >= dblog.runtime.transaction-wait-timeout when dblog.boot-mode=runtime or startup-check",
              "runtime",
              "maxWindowDuration");
    }

    if (properties.getRuntime().getMaxConsecutiveWindowTimeouts() < 0) {
      valid &=
          violation(
              context,
              "dblog.runtime.max-consecutive-window-timeouts must be >= 0 when dblog.boot-mode=runtime or startup-check",
              "runtime",
              "maxConsecutiveWindowTimeouts");
    }

    Duration checkpointMaxInterval = properties.getCheckpoint().getMaxInterval();
    if (checkpointMaxInterval == null
        || checkpointMaxInterval.isZero()
        || checkpointMaxInterval.isNegative()) {
      valid &=
          violation(
              context,
              "dblog.checkpoint.max-interval must be > 0 when dblog.boot-mode=runtime or startup-check",
              "checkpoint",
              "maxInterval");
    }

    Duration heartbeatInterval = properties.getHeartbeat().getInterval();
    if (heartbeatInterval == null
        || heartbeatInterval.isZero()
        || heartbeatInterval.isNegative()) {
      valid &=
          violation(
              context,
              "dblog.heartbeat.interval must be > 0 when dblog.boot-mode=runtime or startup-check",
              "heartbeat",
              "interval");
    }

    if (!DbLogPropertiesValidationSupport.hasExplicitOutputSink(properties)) {
      valid &=
          violation(
              context,
              "At least one explicit output sink must be configured when dblog.boot-mode=runtime or startup-check; "
                  + "configure NDJSON, typed H2, JDBC target apply, or set dblog.sink.noop.enabled=true to discard intentionally",
              "sink");
    }

    if (!DbLogPropertiesValidationSupport.hasNonBlankEntries(properties.getSource().getTables())) {
      valid &=
          violation(
              context,
              "dblog.source.tables must not be empty when dblog.boot-mode=runtime or startup-check",
              "source",
              "tables");
    } else if (!DbLogPropertiesValidationSupport.usesTwoPartNames(properties.getSource().getTables())) {
      valid &=
          violation(
              context,
              "dblog.source.tables must use adapter-native two-part names such as schema.table when dblog.boot-mode=runtime or startup-check",
              "source",
              "tables");
    }

    if (properties.getControlPlane().isEnabled()) {
      try {
        ControlPlaneHttpServer.normalizeAllowedHosts(properties.getControlPlane().getAllowedHosts());
      } catch (IllegalArgumentException e) {
        valid &=
            violation(
                context,
                "dblog.control-plane.allowed-hosts entries must be host names, optionally with a port, when dblog.control-plane.enabled=true",
                "controlPlane",
                "allowedHosts");
      }
    }

    String adapter = DbLogPropertiesValidationSupport.normalizedAdapter(properties.getSource().getAdapter());
    switch (adapter) {
      case "mysql" -> {
        if (!DbLogPropertiesValidationSupport.hasText(properties.getSource().getMysql().getJdbcUrl())) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.jdbc-url must not be blank when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "jdbcUrl");
        }
        if (!DbLogPropertiesValidationSupport.hasText(properties.getSource().getMysql().getUsername())) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.username must not be blank when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "username");
        }
        Integer mysqlPort = properties.getSource().getMysql().getPort();
        if (mysqlPort != null && (mysqlPort <= 0 || mysqlPort > 65535)) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.port must be between 1 and 65535 when configured",
                  "source",
                  "mysql",
                  "port");
        }
        Long mysqlServerId = properties.getSource().getMysql().getServerId();
        if (mysqlServerId == null || mysqlServerId <= 0L) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.server-id must be > 0 when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "serverId");
        }
        Duration mysqlConnectTimeout = properties.getSource().getMysql().getConnectTimeout();
        if (!isPositive(mysqlConnectTimeout)) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.connect-timeout must be > 0 when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "connectTimeout");
        }
        Duration mysqlHeartbeatInterval = properties.getSource().getMysql().getHeartbeatInterval();
        boolean validMysqlHeartbeatInterval = isPositive(mysqlHeartbeatInterval);
        if (!validMysqlHeartbeatInterval) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.heartbeat-interval must be > 0 when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "heartbeatInterval");
        }
        Duration mysqlKeepAliveInterval = properties.getSource().getMysql().getKeepAliveInterval();
        boolean validMysqlKeepAliveInterval = isPositive(mysqlKeepAliveInterval);
        if (!validMysqlKeepAliveInterval) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.keep-alive-interval must be > 0 when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "keepAliveInterval");
        } else if (validMysqlHeartbeatInterval
            && mysqlKeepAliveInterval.compareTo(mysqlHeartbeatInterval) <= 0) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.keep-alive-interval must be > dblog.source.mysql.heartbeat-interval when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "keepAliveInterval");
        }
        Duration mysqlNetWriteTimeout = properties.getSource().getMysql().getNetWriteTimeout();
        if (!isPositive(mysqlNetWriteTimeout)) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.net-write-timeout must be > 0 when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "netWriteTimeout");
        }
        Duration mysqlReconnectBackoff = properties.getSource().getMysql().getReconnectBackoff();
        if (!isPositive(mysqlReconnectBackoff)) {
          valid &=
              violation(
                  context,
                  "dblog.source.mysql.reconnect-backoff must be > 0 when dblog.source.adapter=mysql and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "mysql",
                  "reconnectBackoff");
        }
      }
      case "postgres" -> {
        if (!DbLogPropertiesValidationSupport.hasText(properties.getSource().getPostgres().getJdbcUrl())) {
          valid &=
              violation(
                  context,
                  "dblog.source.postgres.jdbc-url must not be blank when dblog.source.adapter=postgres and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "postgres",
                  "jdbcUrl");
        }
        if (!DbLogPropertiesValidationSupport.hasText(properties.getSource().getPostgres().getUsername())) {
          valid &=
              violation(
                  context,
                  "dblog.source.postgres.username must not be blank when dblog.source.adapter=postgres and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "postgres",
                  "username");
        }
        Duration postgresStatusInterval = properties.getSource().getPostgres().getStatusInterval();
        if (!isPositive(postgresStatusInterval)) {
          valid &=
              violation(
                  context,
                  "dblog.source.postgres.status-interval must be > 0 when dblog.source.adapter=postgres and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "postgres",
                  "statusInterval");
        } else if (postgresStatusInterval.compareTo(MAX_POSTGRES_STATUS_INTERVAL) > 0) {
          valid &=
              violation(
                  context,
                  "dblog.source.postgres.status-interval must be <= 2147483647ms when dblog.source.adapter=postgres and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "postgres",
                  "statusInterval");
        }
        Duration postgresReconnectBackoff =
            properties.getSource().getPostgres().getReconnectBackoff();
        if (!isPositive(postgresReconnectBackoff)) {
          valid &=
              violation(
                  context,
                  "dblog.source.postgres.reconnect-backoff must be > 0 when dblog.source.adapter=postgres and dblog.boot-mode=runtime or startup-check",
                  "source",
                  "postgres",
                  "reconnectBackoff");
        }
      }
      default -> {
        // adapter presence/support already handled above
      }
    }
    return valid;
  }

  private static boolean isPositive(Duration duration) {
    return duration != null && !duration.isZero() && !duration.isNegative();
  }

  private static boolean violation(
      ConstraintValidatorContext context, String message, String firstNode, String... otherNodes) {
    ConstraintValidatorContext.ConstraintViolationBuilder.NodeBuilderCustomizableContext builder =
        context.buildConstraintViolationWithTemplate(message).addPropertyNode(firstNode);
    for (int index = 0; index < otherNodes.length - 1; index++) {
      builder = builder.addPropertyNode(otherNodes[index]);
    }
    if (otherNodes.length > 0) {
      builder.addPropertyNode(otherNodes[otherNodes.length - 1]).addConstraintViolation();
    } else {
      builder.addConstraintViolation();
    }
    return false;
  }
}
