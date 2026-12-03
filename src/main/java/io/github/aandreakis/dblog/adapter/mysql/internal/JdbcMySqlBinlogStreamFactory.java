package io.github.aandreakis.dblog.adapter.mysql.internal;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.GtidSet;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.MySqlGtid;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XAPrepareEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializationException;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.MissingTableMapEventException;
import com.github.shyiko.mysql.binlog.network.IdentityVerificationException;
import com.github.shyiko.mysql.binlog.network.ServerException;
import com.github.shyiko.mysql.binlog.network.SocketFactory;
import io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException;
import io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition;
import io.github.aandreakis.dblog.runtime.sql.BoundedSourceEventQueue;
import io.github.aandreakis.dblog.runtime.sql.SourceFlowControlSnapshot;
import java.io.IOException;
import java.io.Serializable;
import java.net.Socket;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thin MySQL binlog stream wrapper built directly on mysql-binlog-connector-java.
 *
 * <p>Third-party event classes are translated into the smaller DBLog-owned {@link
 * MySqlBinlogMessage} hierarchy before the rest of the adapter sees them.
 */
public final class JdbcMySqlBinlogStreamFactory implements MySqlBinlogStreamFactory {
  private static final int MYSQL_ERR_MASTER_FATAL_ERROR_READING_BINLOG = 1236;

  @Override
  public MySqlBinlogStream open(MySqlBinlogStreamRequest request) throws SQLException {
    Objects.requireNonNull(request, "request");
    BinaryLogClient client =
        new BinaryLogClient(
            request.hostname(),
            request.port(),
            request.databaseName(),
            request.username(),
            request.password());
    client.setEventDeserializer(createEventDeserializer());
    configureClientConnectionOptions(client, request);
    configureStartPosition(client, request);

    BoundedSourceEventQueue<MySqlBinlogMessage> queue =
        new BoundedSourceEventQueue<>("mysql", request.sourceEventQueueCapacity());
    AtomicReference<Exception> failure = new AtomicReference<>();
    AtomicBoolean closedByCaller = new AtomicBoolean();
    AtomicReference<String> currentBinlogFilename =
        new AtomicReference<>(
            request.startPosition() == null ? null : request.startPosition().binlogFilename());
    AtomicReference<GtidSet> currentGtidSet =
        new AtomicReference<>(initialGtidSet(request.startPosition()));
    final Object gtidSetLock = new Object();
    AtomicReference<MySqlSourcePosition> currentPosition =
        new AtomicReference<>(request.startPosition());
    AtomicReference<MySqlSourcePosition> initialConnectedPosition = new AtomicReference<>();

    client.registerLifecycleListener(
        new BinaryLogClient.AbstractLifecycleListener() {
          @Override
          public void onConnect(BinaryLogClient connectedClient) {
            recordInitialConnectedPosition(
                connectedClient,
                currentBinlogFilename,
                currentGtidSet,
                gtidSetLock,
                currentPosition,
                initialConnectedPosition);
          }

          @Override
          public void onCommunicationFailure(BinaryLogClient ignored, Exception ex) {
            handleCommunicationFailure(failure, queue, ex);
          }

          @Override
          public void onEventDeserializationFailure(BinaryLogClient ignored, Exception ex) {
            handleEventDeserializationFailure(client, closedByCaller, failure, queue, ex);
          }

          @Override
          public void onDisconnect(BinaryLogClient ignored) {
            if (!closedByCaller.get()) {
              SQLTransientConnectionException wrapped =
                  new SQLTransientConnectionException(
                      "MySQL binlog stream disconnected unexpectedly");
              recordStreamFailure(failure, queue, wrapped, false);
            }
          }
        });

    client.registerEventListener(
        event -> {
          try {
            MySqlBinlogMessage translated =
                translate(
                    event,
                    client,
                    currentBinlogFilename,
                    currentGtidSet,
                    currentPosition,
                    gtidSetLock);
            if (translated != null) {
              queue.enqueue(translated);
            }
          } catch (RuntimeException ex) {
            handleEventTranslationFailure(client, closedByCaller, failure, queue, ex);
          }
        });

    try {
      long timeoutMillis = request.connectTimeout() == null ? 3000L : request.connectTimeout().toMillis();
      client.connect(timeoutMillis);
      if (initialConnectedPosition.get() == null) {
        recordInitialConnectedPosition(
            client,
            currentBinlogFilename,
            currentGtidSet,
            gtidSetLock,
            currentPosition,
            initialConnectedPosition);
      }
      return new QueueingMySqlBinlogStream(
          client, queue, failure, closedByCaller, currentPosition, initialConnectedPosition);
    } catch (IOException | TimeoutException ex) {
      try {
        closedByCaller.set(true);
        client.disconnect();
      } catch (IOException disconnectEx) {
        ex.addSuppressed(disconnectEx);
      }
      Exception directFailure = classifyStreamFailure(ex, "Failed to open MySQL binlog stream");
      Exception recordedFailure = failure.get();
      Exception classified =
          findServerException(ex) != null
                  || recordedFailure == null
                  || recordedFailure instanceof SQLTransientConnectionException
              ? directFailure
              : recordedFailure;
      throw toSqlExceptionOrRethrow(classified);
    }
  }

  static EventDeserializer createEventDeserializer() {
    EventDeserializer eventDeserializer = new EventDeserializer();
    eventDeserializer.setCompatibilityMode(
        EventDeserializer.CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY,
        EventDeserializer.CompatibilityMode.DATE_AND_TIME_AS_LONG_MICRO);
    return eventDeserializer;
  }

  static void recordInitialConnectedPosition(
      BinaryLogClient client,
      AtomicReference<String> currentBinlogFilename,
      AtomicReference<GtidSet> currentGtidSet,
      Object gtidSetLock,
      AtomicReference<MySqlSourcePosition> currentPosition,
      AtomicReference<MySqlSourcePosition> initialConnectedPosition) {
    String filename = client.getBinlogFilename();
    if (filename == null || filename.isBlank()) {
      filename = currentBinlogFilename.get();
    }
    if (filename == null || filename.isBlank()) {
      return;
    }
    MySqlSourcePosition connected =
        new MySqlSourcePosition(
            filename, client.getBinlogPosition(), gtidStateValue(currentGtidSet, gtidSetLock));
    if (initialConnectedPosition.compareAndSet(null, connected)) {
      currentBinlogFilename.set(filename);
      currentPosition.set(connected);
    }
  }

  static void handleCommunicationFailure(
      AtomicReference<Exception> failure,
      BoundedSourceEventQueue<MySqlBinlogMessage> queue,
      Exception ex) {
    Exception classified = classifyStreamFailure(ex, "MySQL binlog stream error");
    recordStreamFailure(
        failure, queue, classified, !(classified instanceof SQLTransientConnectionException));
  }

  static void handleEventTranslationFailure(
      BinaryLogClient client,
      AtomicBoolean closedByCaller,
      AtomicReference<Exception> failure,
      BoundedSourceEventQueue<MySqlBinlogMessage> queue,
      RuntimeException ex) {
    SQLException wrapped =
        new SQLException("Failed to translate MySQL binlog event into the message shape", ex);
    recordStreamFailure(failure, queue, wrapped, true);
    disconnectAfterStreamFailure(client, closedByCaller, failure);
  }

  static void handleEventDeserializationFailure(
      BinaryLogClient client,
      AtomicBoolean closedByCaller,
      AtomicReference<Exception> failure,
      BoundedSourceEventQueue<MySqlBinlogMessage> queue,
      Exception ex) {
    Exception classified =
        classifyStreamFailure(ex, "MySQL binlog stream event deserialization failure");
    recordStreamFailure(
        failure, queue, classified, !(classified instanceof SQLTransientConnectionException));
    disconnectAfterStreamFailure(client, closedByCaller, failure);
  }

  private static void disconnectAfterStreamFailure(
      BinaryLogClient client,
      AtomicBoolean closedByCaller,
      AtomicReference<Exception> failure) {
    try {
      closedByCaller.set(true);
      client.disconnect();
    } catch (IOException disconnectEx) {
      Exception recorded = failure.get();
      if (recorded != null) {
        recorded.addSuppressed(disconnectEx);
      }
    }
  }

  static void recordStreamFailure(
      AtomicReference<Exception> failure,
      BoundedSourceEventQueue<MySqlBinlogMessage> queue,
      Exception candidate,
      boolean upgradeGenericDisconnect) {
    while (true) {
      Exception existing = failure.get();
      if (existing == null) {
        if (failure.compareAndSet(null, candidate)) {
          queue.markFailed(candidate);
          return;
        }
        continue;
      }
      if (upgradeGenericDisconnect
          && existing instanceof SQLTransientConnectionException
          && !(candidate instanceof SQLTransientConnectionException)) {
        if (failure.compareAndSet(existing, candidate)) {
          queue.markFailed(candidate);
          return;
        }
        continue;
      }
      return;
    }
  }

  static Exception classifyStreamFailure(Exception ex, String fallbackMessage) {
    Objects.requireNonNull(ex, "ex");
    Objects.requireNonNull(fallbackMessage, "fallbackMessage");
    ServerException serverException = findServerException(ex);
    if (serverException != null) {
      int errorCode = serverException.getErrorCode();
      String sqlState = serverException.getSqlState();
      if (errorCode == MYSQL_ERR_MASTER_FATAL_ERROR_READING_BINLOG) {
        return classifyError1236(serverException, sqlState);
      }
      return new SQLException(
          "MySQL binlog server error " + errorCode + ": " + serverException.getMessage(),
          sqlState,
          errorCode,
          serverException);
    }
    if (isTransientTransportFailure(ex)) {
      return new SQLTransientConnectionException(fallbackMessage, ex);
    }
    IdentityVerificationException identityException = findIdentityVerificationException(ex);
    if (identityException != null) {
      return new SQLException(
          "MySQL binlog TLS identity verification failed: " + identityException.getMessage(),
          identityException);
    }
    return new SQLException(fallbackMessage, ex);
  }

  private static IdentityVerificationException findIdentityVerificationException(
      Throwable failure) {
    Throwable current = failure;
    while (current != null) {
      if (current instanceof IdentityVerificationException identityException) {
        return identityException;
      }
      current = current.getCause();
    }
    return null;
  }

  private static Exception classifyError1236(ServerException serverException, String sqlState) {
    String message = serverException.getMessage();
    String lower = message == null ? "" : message.toLowerCase(Locale.ROOT);
    if (isError1236TransientConnectionEviction(lower)) {
      return new SQLTransientConnectionException(
          "MySQL binlog server error "
              + MYSQL_ERR_MASTER_FATAL_ERROR_READING_BINLOG
              + (sqlState == null || sqlState.isBlank() ? "" : " (SQLState=" + sqlState + ")")
              + ": "
              + message,
          sqlState,
          MYSQL_ERR_MASTER_FATAL_ERROR_READING_BINLOG,
          serverException);
    }
    if (isError1236BinlogHistoryUnavailable(lower)) {
      return SourceRequiresFullDumpException.sourceLevel(
          "MySQL binlog server reported fatal binlog error "
              + MYSQL_ERR_MASTER_FATAL_ERROR_READING_BINLOG
              + (sqlState == null || sqlState.isBlank() ? "" : " (SQLState=" + sqlState + ")")
              + ": "
              + message
              + ", full dump required because required binlog history is unavailable",
          serverException);
    }
    return new SQLException(
        "MySQL binlog server error "
            + MYSQL_ERR_MASTER_FATAL_ERROR_READING_BINLOG
            + ": "
            + message,
        sqlState,
        MYSQL_ERR_MASTER_FATAL_ERROR_READING_BINLOG,
        serverException);
  }

  private static boolean isError1236TransientConnectionEviction(String lowerMessage) {
    return lowerMessage.contains("same server_uuid")
        || lowerMessage.contains("same server_id")
        || lowerMessage.contains("same server id")
        || lowerMessage.contains("duplicate server_id")
        || lowerMessage.contains("killed the dump thread")
        || lowerMessage.contains("killed dump thread");
  }

  private static boolean isError1236BinlogHistoryUnavailable(String lowerMessage) {
    return lowerMessage.contains("purged")
        || lowerMessage.contains("could not find first log file")
        || lowerMessage.contains("position > file size")
        || lowerMessage.contains("impossible position")
        || lowerMessage.contains("could not open log file")
        || lowerMessage.contains("binlog truncated")
        || lowerMessage.contains("binlog is corrupted")
        || lowerMessage.contains("bogus data in log event")
        || (lowerMessage.contains("binary log")
            && (lowerMessage.contains("not found")
                || lowerMessage.contains("missing")
                || lowerMessage.contains("cannot find")
                || lowerMessage.contains("does not exist")));
  }

  private static boolean isTransientTransportFailure(Throwable failure) {
    Throwable current = failure;
    while (current != null) {
      if (current instanceof EventDataDeserializationException) {
        current = current.getCause();
        continue;
      }
      if (current instanceof MissingTableMapEventException
          || current instanceof IdentityVerificationException) {
        return false;
      }
      if (current instanceof IOException || current instanceof TimeoutException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  private static ServerException findServerException(Throwable failure) {
    Throwable current = failure;
    while (current != null) {
      if (current instanceof ServerException serverException) {
        return serverException;
      }
      current = current.getCause();
    }
    return null;
  }

  private static SQLException toSqlExceptionOrRethrow(Exception streamFailure) {
    if (streamFailure instanceof SQLException sqlException) {
      return sqlException;
    }
    if (streamFailure instanceof RuntimeException runtimeException) {
      throw runtimeException;
    }
    return new SQLException("MySQL binlog stream failed", streamFailure);
  }

  static void configureStartPosition(BinaryLogClient client, MySqlBinlogStreamRequest request) {
    Objects.requireNonNull(client, "client");
    Objects.requireNonNull(request, "request");
    if (request.startPosition() == null) {
      return;
    }
    client.setBinlogFilename(request.startPosition().binlogFilename());
    client.setBinlogPosition(request.startPosition().binlogPosition());
    if (request.startPosition().gtidSet() != null) {
      client.setGtidSet(request.startPosition().gtidSet());
      client.setUseBinlogFilenamePositionInGtidMode(!request.useGtidResume());
    }
  }

  static void configureClientConnectionOptions(
      BinaryLogClient client, MySqlBinlogStreamRequest request) {
    Objects.requireNonNull(client, "client");
    Objects.requireNonNull(request, "request");
    client.setServerId(request.serverId());
    // Disable BinaryLogClient's internal blc-keepalive auto-reconnect loop. Our onDisconnect
    // listener permanently poisons BoundedSourceEventQueue so DBLog's RetryingWatermarkWindowRuntime
    // owns the full reopen lifecycle; letting blc-keepalive reconnect silently behind DBLog's back
    // drops events into the poisoned queue and races on server-id. Server-side binlog heartbeats
    // (SET @master_heartbeat_period via setHeartbeatInterval) remain active independently of
    // setKeepAlive(false), and socket TCP keepalive + SO_TIMEOUT surface dead connections cleanly.
    client.setKeepAlive(false);
    if (request.connectTimeout() != null) {
      client.setConnectTimeout(request.connectTimeout().toMillis());
    }
    if (request.heartbeatInterval() != null) {
      client.setHeartbeatInterval(Math.max(1L, request.heartbeatInterval().toMillis()));
    }
    if (request.netWriteTimeout() != null) {
      client.setNetWriteTimeout(Math.max(1L, request.netWriteTimeout().toSeconds()));
    }
    int socketReadTimeoutMillis =
        request.heartbeatInterval() != null && request.keepAliveInterval() != null
            ? (int) Math.max(1L, Math.min(Integer.MAX_VALUE, request.keepAliveInterval().toMillis()))
            : 0;
    client.setSocketFactory(createKeepAliveSocketFactory(socketReadTimeoutMillis));
  }

  private static SocketFactory createKeepAliveSocketFactory(int socketReadTimeoutMillis) {
    return () -> {
      Socket socket = new Socket();
      socket.setKeepAlive(true);
      if (socketReadTimeoutMillis > 0) {
        socket.setSoTimeout(socketReadTimeoutMillis);
      }
      return socket;
    };
  }

  static MySqlBinlogMessage translate(
      Event event,
      BinaryLogClient client,
      AtomicReference<String> currentBinlogFilename,
      AtomicReference<GtidSet> currentGtidSet,
      AtomicReference<MySqlSourcePosition> currentPosition) {
    return translate(
        event, client, currentBinlogFilename, currentGtidSet, currentPosition, currentGtidSet);
  }

  static MySqlBinlogMessage translate(
      Event event,
      BinaryLogClient client,
      AtomicReference<String> currentBinlogFilename,
      AtomicReference<GtidSet> currentGtidSet,
      AtomicReference<MySqlSourcePosition> currentPosition,
      Object gtidSetLock) {
    Objects.requireNonNull(event, "event");
    Objects.requireNonNull(client, "client");
    Objects.requireNonNull(currentBinlogFilename, "currentBinlogFilename");
    Objects.requireNonNull(currentGtidSet, "currentGtidSet");
    Objects.requireNonNull(gtidSetLock, "gtidSetLock");

    EventHeaderV4 header = (EventHeaderV4) event.getHeader();
    EventType eventType = header == null ? null : header.getEventType();
    if (eventType != null && failsClosed(eventType)) {
      // Do not update currentPosition or the GTID set: nothing at or past this event may be
      // emitted or checkpointed. The session turns this message into a full-dump-required failure.
      return new MySqlBinlogMessage.UnsupportedEvent(
          eventType.name(),
          new MySqlSourcePosition(
              resolveBinlogFilename(client, currentBinlogFilename),
              header.getNextPosition(),
              gtidStateValue(currentGtidSet, gtidSetLock)),
          Instant.ofEpochMilli(header.getTimestamp()));
    }
    EventData data = event.getData();
    if (data == null) {
      return null;
    }
    Instant eventTimestamp = Instant.ofEpochMilli(header.getTimestamp());

    if (data instanceof RotateEventData rotateEventData) {
      currentBinlogFilename.set(rotateEventData.getBinlogFilename());
      MySqlSourcePosition position =
          new MySqlSourcePosition(
              rotateEventData.getBinlogFilename(),
              rotateEventData.getBinlogPosition(),
              gtidStateValue(currentGtidSet, gtidSetLock));
      return new MySqlBinlogMessage.Rotate(
          rotateEventData.getBinlogFilename(),
          rotateEventData.getBinlogPosition(),
          position,
          eventTimestamp);
    }

    String binlogFilename = resolveBinlogFilename(client, currentBinlogFilename);

    MySqlSourcePosition position =
        new MySqlSourcePosition(
            binlogFilename,
            header.getNextPosition(),
            gtidStateValue(currentGtidSet, gtidSetLock));
    currentPosition.set(position);
    if (data instanceof GtidEventData gtidEventData) {
      updateGtidSet(gtidString(gtidEventData), currentGtidSet, gtidSetLock);
      return new MySqlBinlogMessage.Gtid(gtidString(gtidEventData), position, eventTimestamp);
    }
    if (data instanceof QueryEventData queryEventData) {
      return new MySqlBinlogMessage.Query(
          queryEventData.getDatabase(), queryEventData.getSql(), position, eventTimestamp);
    }
    if (data instanceof TableMapEventData tableMapEventData) {
      TableMapEventMetadata metadata = tableMapEventData.getEventMetadata();
      return new MySqlBinlogMessage.TableMap(
          tableMapEventData.getTableId(),
          tableMapEventData.getDatabase(),
          tableMapEventData.getTable(),
          tableMapEventData.getColumnTypes(),
          tableMapEventData.getColumnMetadata(),
          tableMapEventData.getColumnNullability(),
          metadata == null ? List.of() : copyStrings(metadata.getColumnNames()),
          primaryKeyColumnIndexes(metadata),
          metadata == null ? null : metadata.getSignedness(),
          metadata == null ? List.of() : copyStringArrays(metadata.getEnumStrValues()),
          metadata == null ? List.of() : copyStringArrays(metadata.getSetStrValues()),
          position,
          eventTimestamp);
    }
    if (data instanceof WriteRowsEventData writeRowsEventData) {
      return MySqlBinlogMessage.trustedWriteRows(
          writeRowsEventData.getTableId(),
          rowViews(writeRowsEventData.getRows()),
          writeRowsEventData.getIncludedColumns(),
          position,
          eventTimestamp);
    }
    if (data instanceof UpdateRowsEventData updateRowsEventData) {
      return MySqlBinlogMessage.trustedUpdateRows(
          updateRowsEventData.getTableId(),
          rowChanges(updateRowsEventData.getRows()),
          updateRowsEventData.getIncludedColumnsBeforeUpdate(),
          updateRowsEventData.getIncludedColumns(),
          position,
          eventTimestamp);
    }
    if (data instanceof DeleteRowsEventData deleteRowsEventData) {
      return MySqlBinlogMessage.trustedDeleteRows(
          deleteRowsEventData.getTableId(),
          rowViews(deleteRowsEventData.getRows()),
          deleteRowsEventData.getIncludedColumns(),
          position,
          eventTimestamp);
    }
    if (data instanceof XidEventData xidEventData) {
      return new MySqlBinlogMessage.Commit(
          Long.toString(xidEventData.getXid()), position, eventTimestamp);
    }
    if (data instanceof XAPrepareEventData xaPrepareEventData) {
      byte[] raw = xaPrepareEventData.getData();
      int gtridLength = xaPrepareEventData.getGtridLength();
      int bqualLength = xaPrepareEventData.getBqualLength();
      if (raw == null
          || gtridLength < 0
          || bqualLength < 0
          || gtridLength + bqualLength > raw.length) {
        throw new IllegalStateException("MySQL XA_PREPARE event contained invalid XID lengths");
      }
      byte[] gtrid = Arrays.copyOfRange(raw, 0, gtridLength);
      byte[] bqual = Arrays.copyOfRange(raw, gtridLength, gtridLength + bqualLength);
      return new MySqlBinlogMessage.XaPrepare(
          xaPrepareEventData.isOnePhase(),
          xaPrepareEventData.getFormatID(),
          gtrid,
          bqual,
          position,
          eventTimestamp);
    }
    return null;
  }

  private static String resolveBinlogFilename(
      BinaryLogClient client, AtomicReference<String> currentBinlogFilename) {
    String binlogFilename = currentBinlogFilename.get();
    if (binlogFilename == null || binlogFilename.isBlank()) {
      binlogFilename = client.getBinlogFilename();
      currentBinlogFilename.set(binlogFilename);
    }
    if (binlogFilename == null || binlogFilename.isBlank()) {
      throw new IllegalStateException(
          "MySQL binlog event arrived before the current binlog filename was known");
    }
    return binlogFilename;
  }

  /**
   * Explicit per-type decision for every event type the connector knows. {@code true} means the
   * event may carry row changes or transaction identity the adapter cannot decode, so skipping it
   * would lose data or checkpoint past it: the stream surfaces an {@link
   * MySqlBinlogMessage.UnsupportedEvent} instead. {@code false} means the event is translated
   * below or is harmless to ignore.
   */
  static boolean failsClosed(EventType eventType) {
    Objects.requireNonNull(eventType, "eventType");
    return switch (eventType) {
      // Translated into MySqlBinlogMessage variants through their event data.
      case QUERY,
          ROTATE,
          TABLE_MAP,
          WRITE_ROWS,
          UPDATE_ROWS,
          DELETE_ROWS,
          EXT_WRITE_ROWS,
          EXT_UPDATE_ROWS,
          EXT_DELETE_ROWS,
          XID,
          GTID,
          XA_PREPARE -> false;
      // Carry no row change and no transaction identity the adapter needs: file framing, GTID
      // bookkeeping, heartbeats, informational row-query text, statement-format context that
      // only precedes a QUERY event, anonymous GTIDs (GTID mode off), group replication markers.
      case START_V3,
          STOP,
          FORMAT_DESCRIPTION,
          PREVIOUS_GTIDS,
          HEARTBEAT,
          IGNORABLE,
          ROWS_QUERY,
          INTVAR,
          RAND,
          USER_VAR,
          SLAVE,
          ANONYMOUS_GTID,
          TRANSACTION_CONTEXT,
          VIEW_CHANGE -> false;
      // MariaDB-only event types; never sent by a MySQL server.
      case ANNOTATE_ROWS, BINLOG_CHECKPOINT, MARIADB_GTID, MARIADB_GTID_LIST -> false;
      // Compressed transactions (binlog_transaction_compression), partial JSON updates
      // (binlog_row_value_options=PARTIAL_JSON), event numbers the connector does not know (for
      // example tagged GTIDs on MySQL 8.4+), pre-GA row events, incidents (changes may be
      // missing from the binlog) and statement-format LOAD DATA.
      case UNKNOWN,
          TRANSACTION_PAYLOAD,
          PARTIAL_UPDATE_ROWS_EVENT,
          PRE_GA_WRITE_ROWS,
          PRE_GA_UPDATE_ROWS,
          PRE_GA_DELETE_ROWS,
          INCIDENT,
          LOAD,
          NEW_LOAD,
          CREATE_FILE,
          APPEND_BLOCK,
          EXEC_LOAD,
          DELETE_FILE,
          BEGIN_LOAD_QUERY,
          EXECUTE_LOAD_QUERY -> true;
    };
  }

  private static void updateGtidSet(
      String observedGtid, AtomicReference<GtidSet> currentGtidSet, Object gtidSetLock) {
    if (observedGtid == null) {
      return;
    }
    synchronized (gtidSetLock) {
      GtidSet existing = currentGtidSet.get();
      if (existing == null) {
        currentGtidSet.set(new GtidSet(observedGtid));
        return;
      }
      existing.add(observedGtid);
    }
  }

  private static GtidSet initialGtidSet(MySqlSourcePosition startPosition) {
    if (startPosition == null || startPosition.gtidSet() == null) {
      return null;
    }
    return new GtidSet(startPosition.gtidSet());
  }

  static String gtidStateValue(AtomicReference<GtidSet> currentGtidSet, Object gtidSetLock) {
    synchronized (gtidSetLock) {
      GtidSet current = currentGtidSet.get();
      return current == null ? null : current.toString();
    }
  }

  private static List<Object[]> rowViews(List<Serializable[]> rows) {
    List<Object[]> viewed = new ArrayList<>(rows.size());
    for (Serializable[] row : rows) {
      viewed.add(row);
    }
    return viewed;
  }

  private static List<MySqlBinlogMessage.RowChange> rowChanges(
      List<Map.Entry<Serializable[], Serializable[]>> rowChanges) {
    List<MySqlBinlogMessage.RowChange> copied = new ArrayList<>(rowChanges.size());
    for (Map.Entry<Serializable[], Serializable[]> rowChange : rowChanges) {
      copied.add(new MySqlBinlogMessage.RowChange(rowChange.getKey(), rowChange.getValue()));
    }
    return copied;
  }

  private static String gtidString(GtidEventData gtidEventData) {
    Objects.requireNonNull(gtidEventData, "gtidEventData");
    MySqlGtid mySqlGtid = gtidEventData.getMySqlGtid();
    return mySqlGtid == null ? null : mySqlGtid.toString();
  }

  private static List<String> copyStrings(List<String> values) {
    return values == null ? List.of() : List.copyOf(values);
  }

  private static List<String[]> copyStringArrays(List<String[]> values) {
    if (values == null) {
      return List.of();
    }
    List<String[]> copied = new ArrayList<>(values.size());
    for (String[] value : values) {
      copied.add(value == null ? new String[0] : value.clone());
    }
    return List.copyOf(copied);
  }

  private static List<Integer> primaryKeyColumnIndexes(TableMapEventMetadata metadata) {
    if (metadata == null) {
      return List.of();
    }
    LinkedHashSet<Integer> indexes = new LinkedHashSet<>();
    if (metadata.getSimplePrimaryKeys() != null) {
      indexes.addAll(metadata.getSimplePrimaryKeys());
    }
    if (metadata.getPrimaryKeysWithPrefix() != null) {
      indexes.addAll(metadata.getPrimaryKeysWithPrefix().keySet());
    }
    return List.copyOf(indexes);
  }

  private static final class QueueingMySqlBinlogStream implements MySqlBinlogStream {
    private final BinaryLogClient client;
    private final BoundedSourceEventQueue<MySqlBinlogMessage> queue;
    private final AtomicReference<Exception> failure;
    private final AtomicBoolean closedByCaller;
    private final AtomicReference<MySqlSourcePosition> currentPosition;
    private final AtomicReference<MySqlSourcePosition> initialConnectedPosition;

    private QueueingMySqlBinlogStream(
        BinaryLogClient client,
        BoundedSourceEventQueue<MySqlBinlogMessage> queue,
        AtomicReference<Exception> failure,
        AtomicBoolean closedByCaller,
        AtomicReference<MySqlSourcePosition> currentPosition,
        AtomicReference<MySqlSourcePosition> initialConnectedPosition) {
      this.client = Objects.requireNonNull(client, "client");
      this.queue = Objects.requireNonNull(queue, "queue");
      this.failure = Objects.requireNonNull(failure, "failure");
      this.closedByCaller = Objects.requireNonNull(closedByCaller, "closedByCaller");
      this.currentPosition = Objects.requireNonNull(currentPosition, "currentPosition");
      this.initialConnectedPosition =
          Objects.requireNonNull(initialConnectedPosition, "initialConnectedPosition");
    }

    @Override
    public Optional<MySqlBinlogMessage> readMessage() throws SQLException {
      Exception streamFailure = failure.get();
      if (streamFailure != null && queue.depth() == 0) {
        throw toSqlExceptionOrRethrow(streamFailure);
      }
      Optional<MySqlBinlogMessage> message = queue.pollNow();
      if (message.isPresent()) {
        return message;
      }
      streamFailure = failure.get();
      if (streamFailure != null && queue.depth() == 0) {
        throw toSqlExceptionOrRethrow(streamFailure);
      }
      return Optional.empty();
    }

    @Override
    public void close() throws SQLException {
      try {
        closedByCaller.set(true);
        queue.close();
        client.disconnect();
      } catch (IOException ex) {
        throw new SQLException("Failed to close MySQL binlog stream", ex);
      }
    }

    @Override
    public SourceFlowControlSnapshot sourceFlowControlSnapshot() {
      return queue.snapshot();
    }

    @Override
    public Optional<MySqlSourcePosition> connectedPosition() {
      return Optional.ofNullable(currentPosition.get());
    }

    @Override
    public Optional<MySqlSourcePosition> initialConnectedPosition() {
      return Optional.ofNullable(initialConnectedPosition.get());
    }
  }
}
