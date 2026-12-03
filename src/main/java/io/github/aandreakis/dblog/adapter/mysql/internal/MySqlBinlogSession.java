package io.github.aandreakis.dblog.adapter.mysql.internal;

import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import io.github.aandreakis.dblog.adapter.api.SourceRequiresFullDumpException;
import io.github.aandreakis.dblog.adapter.api.SourceSchemaUncertaintyException;
import io.github.aandreakis.dblog.adapter.mysql.MySqlBinlogTransaction;
import io.github.aandreakis.dblog.adapter.mysql.MySqlDialect;
import io.github.aandreakis.dblog.adapter.mysql.MySqlSourcePosition;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.PrimaryKeyHash;
import io.github.aandreakis.dblog.core.model.RowLayout;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.core.reconcile.HeartbeatMetadata;
import io.github.aandreakis.dblog.core.reconcile.WatermarkMetadata;
import io.github.aandreakis.dblog.core.schema.ColumnDefinition;
import io.github.aandreakis.dblog.core.schema.NeutralValueNormalizer;
import io.github.aandreakis.dblog.core.schema.TableSchema;
import io.github.aandreakis.dblog.runtime.sql.SourceFlowControlSnapshot;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Calendar;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * First MySQL binlog message session.
 *
 * <p>This is intentionally narrower than the broader runtime session: it can decode the current
 * MySQL binlog messages into committed transactions, surface metadata watermark and
 * heartbeat events, and fail closed on unsupported query/metadata conditions. Destructive live
 * DDL, selected-column table-map or row-tuple drift, and live primary-key updates are surfaced
 * as full-dump-required adapter signals so the checkpoint-owning wrapper can persist the
 * operator recovery state before rethrowing.
 */
public final class MySqlBinlogSession implements MySqlTransactionStream {
  private static final Logger log = LoggerFactory.getLogger(MySqlBinlogSession.class);

  private static final TimeZone GMT_TIMEZONE = TimeZone.getTimeZone("GMT");

  /**
   * {@code 1582-10-15T00:00:00Z}. {@code UnixTime.from} switches to a GMT {@code GregorianCalendar}
   * below this instant, so decoding must switch with it.
   */
  private static final long GREGORIAN_CUTOVER_EPOCH_MILLI = -12219292800000L;

  private static final Object SKIP_DECODED_VALUE = new Object();
  private static final UserValueDecoder SKIP_DECODER = value -> SKIP_DECODED_VALUE;
  private static final UserValueDecoder RAW_VALUE_DECODER = value -> value;

  /**
   * Matches DBLog's own metadata bootstrap DDL when it leaks into the binlog because the
   * connection user lacks {@code SESSION_VARIABLES_ADMIN}. The regex uses backtick-quoted
   * schema/table identifiers so it cannot collide with user tables whose names merely
   * contain the substring {@code dblog_meta}. Used together with
   * {@link java.util.regex.Matcher#matches} (not {@code find}) so the whole statement must
   * line up, not just a prefix. See {@link MySqlBinlogBypass} for the primary bypass path.
   */
  private static final Pattern METADATA_BOOTSTRAP_DDL =
      Pattern.compile(
          "CREATE\\s+(?:DATABASE|SCHEMA)\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?`DBLOG_META`\\s*|"
              + "CREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?`DBLOG_META`\\.`(?:WATERMARKS|HEARTBEATS)`.*");

  private static final AtomicBoolean METADATA_BOOTSTRAP_FALLBACK_WARNED = new AtomicBoolean(false);

  private static final Pattern METADATA_DML =
      Pattern.compile(
          "(?:INSERT|REPLACE)\\s+INTO\\s+(?:`DBLOG_META`\\.)?`(?:WATERMARKS|HEARTBEATS)`(?:\\s.*|$)|"
              + "UPDATE\\s+(?:`DBLOG_META`\\.)?`(?:WATERMARKS|HEARTBEATS)`(?:\\s.*|$)",
          Pattern.DOTALL);

  private static final Pattern ROW_OR_SCHEMA_AFFECTING_DDL =
      Pattern.compile(
          "(?:TRUNCATE(?:\\s+TABLE)?|ALTER\\s+TABLE|DROP\\s+TABLE|"
              + "RENAME\\s+TABLE|CREATE\\s+TABLE|"
              // DROP INDEX `PRIMARY` ON t drops the primary key, exactly like ALTER TABLE
              + "DROP\\s+INDEX\\s+[`\"]?PRIMARY[`\"]?\\s+ON|"
              + "DROP\\s+(?:DATABASE|SCHEMA))(?:\\s+|(?=[`\"]))(.*)",
          Pattern.DOTALL);

  private static final Pattern DROP_DATABASE_DDL =
      Pattern.compile(
          "DROP\\s+(?:DATABASE|SCHEMA)(?:\\s+IF\\s+EXISTS)?(?:\\s+|(?=[`\"]))(.+)",
          Pattern.DOTALL);

  /**
   * Matches DDL families that are safe for DBLog to skip even when they arrive on the
   * captured database. These statements either target server-wide objects (users, privileges,
   * session variables) or are storage-only operations on a table that do not change the row
   * state DBLog replicates or the column-surface DBLog fingerprints. Used with
   * {@link java.util.regex.Matcher#matches} so a full-statement prefix match is required.
   *
   * <p>Statements that DO change row state (TRUNCATE) or the schema fingerprint
   * (ALTER/RENAME/DROP/CREATE TABLE) are intentionally NOT listed here and continue to fail
   * closed via {@link #unsupportedDdlReason}. Skipping TRUNCATE on a captured table would
   * silently diverge the target from source; skipping ALTER TABLE would mask schema drift
   * that spec §18 requires to fail closed.
   */
  private static final Pattern BENIGN_ADMIN_DDL =
      Pattern.compile(
          // privilege management
          "(GRANT|REVOKE)\\s+.*|"
              // users
              + "(CREATE|DROP|ALTER|RENAME)\\s+USER(\\s+.*|$)|"
              // stored routines / triggers / views / events (definer prefix optional)
              + "(CREATE|DROP|ALTER)\\s+(DEFINER\\s*=\\s*\\S+\\s+)?"
              + "(PROCEDURE|FUNCTION|TRIGGER|VIEW|EVENT)(\\s.*|$)|"
              // views in the form the server logs them:
              // CREATE [OR REPLACE] ALGORITHM=... DEFINER=... SQL SECURITY ... VIEW, and ALTER
              + "(CREATE(\\s+OR\\s+REPLACE)?|ALTER)\\s+(ALGORITHM\\s*=\\s*\\S+\\s+)?"
              + "(DEFINER\\s*=\\s*\\S+\\s+)?(SQL\\s+SECURITY\\s+\\S+\\s+)?VIEW(\\s.*|$)|"
              // indexes (storage-only; column surface fingerprint is unaffected)
              + "(CREATE|DROP)\\s+(UNIQUE\\s+|FULLTEXT\\s+|SPATIAL\\s+)?INDEX\\s+.*|"
              // table maintenance operations that do not alter row state
              + "(ANALYZE|OPTIMIZE|REPAIR|CHECK)\\s+(NO_WRITE_TO_BINLOG\\s+|LOCAL\\s+)?TABLE\\s+.*|"
              // session-scoped temporary tables (never mutate persistent captured table rows/schema)
              + "(CREATE|DROP)\\s+TEMPORARY\\s+TABLE(?:\\s+|(?=[`\"]))(.*)|"
              // server/session housekeeping
              + "FLUSH(\\s+.*|$)|"
              + "SET\\s+.*|"
              + "RESET\\s+.*",
          // DOTALL so multi-line statement bodies (e.g. CREATE PROCEDURE ... BEGIN ... END)
          // are matched as a whole by Matcher.matches(). Without this, the trailing
          // newline-bearing body causes the full-anchored match to fail and the session
          // would fall through to the fatal DDL throw for a benign statement.
          Pattern.DOTALL);

  /**
   * {@code SAVEPOINT <identifier>} inside an application transaction. The server removes the row
   * events a {@code ROLLBACK TO SAVEPOINT} undid from the logged transaction and logs neither that
   * statement nor {@code RELEASE SAVEPOINT} for transactional tables, so the logged
   * {@code SAVEPOINT} is a no-op for the buffered transaction. A logged {@code RELEASE SAVEPOINT}
   * never changes row data either, so it is ignored the same way.
   */
  private static final Pattern SAVEPOINT_STATEMENT =
      Pattern.compile(
          "(?:RELEASE\\s+)?SAVEPOINT(?:\\s+|(?=[`\"]))"
              + "(?:`(?:[^`]|``)+`|\"(?:[^\"]|\"\")+\"|[^\\s`\";]+)\\s*;?");

  /**
   * {@code ROLLBACK [WORK] TO [SAVEPOINT] ...}. The server logs it only when non-transactional
   * tables are involved; the rows it undid may already be in the logged transaction, so it must
   * fail closed whatever the default database.
   */
  private static final Pattern ROLLBACK_TO_SAVEPOINT_STATEMENT =
      Pattern.compile("ROLLBACK(?:\\s+WORK)?\\s+TO(?:\\s.*|[`\"].*)", Pattern.DOTALL);

  private static final AtomicBoolean BENIGN_ADMIN_DDL_WARNED = new AtomicBoolean(false);

  private final String currentRunId;
  private final String currentSourceStreamId;
  private final String sourceId;
  private final boolean caseInsensitiveTableNames;
  private final Map<TableKey, TableSchema> schemasByActualTable;
  private final TableId watermarkTableId;
  private final TableId heartbeatTableId;
  private final MySqlBinlogStream stream;
  private final Map<Long, TableContext> tableContextsById = new HashMap<>();
  private final List<ChangeEvent> currentEvents = new ArrayList<>();
  private final Map<XaXid, List<ChangeEvent>> preparedXaTransactions = new HashMap<>();
  private XaXid currentXaXid;
  private String currentGtid;
  private String currentSyntheticTransactionId;
  private boolean transactionOpen;
  private boolean ownHeartbeatObserved;
  private RuntimeException invalidatedFailure;

  public MySqlBinlogSession(
      String currentRunId,
      String currentSourceStreamId,
      String sourceId,
      List<TableSchema> capturedSchemas,
      MySqlBinlogStream stream) {
    this(currentRunId, currentSourceStreamId, sourceId, capturedSchemas, stream, 0);
  }

  public MySqlBinlogSession(
      String currentRunId,
      String currentSourceStreamId,
      String sourceId,
      List<TableSchema> capturedSchemas,
      MySqlBinlogStream stream,
      int lowerCaseTableNames) {
    this.currentRunId = requireNonBlank(currentRunId, "currentRunId");
    this.currentSourceStreamId = requireNonBlank(currentSourceStreamId, "currentSourceStreamId");
    this.sourceId = requireNonBlank(sourceId, "sourceId");
    this.stream = Objects.requireNonNull(stream, "stream");
    if (lowerCaseTableNames < 0 || lowerCaseTableNames > 2) {
      throw new IllegalArgumentException("lowerCaseTableNames must be in the range 0..2");
    }
    this.caseInsensitiveTableNames = lowerCaseTableNames != 0;
    this.schemasByActualTable =
        new LinkedHashMap<>(indexSchemas(capturedSchemas, this.caseInsensitiveTableNames));
    String metadataDatabaseName = metadataDatabaseName(capturedSchemas, sourceId);
    this.watermarkTableId = WatermarkMetadata.tableIdFor(metadataDatabaseName);
    this.heartbeatTableId = HeartbeatMetadata.tableIdFor(metadataDatabaseName);
  }

  @Override
  public Optional<MySqlBinlogTransaction> readPendingTransaction() throws SQLException {
    if (invalidatedFailure != null) {
      throw new IllegalStateException(
          "MySQL binlog streaming session was invalidated by an earlier failure",
          invalidatedFailure);
    }
    try {
      while (true) {
        Optional<MySqlBinlogMessage> maybeMessage = stream.readMessage();
        if (maybeMessage.isEmpty()) {
          return Optional.empty();
        }
        Optional<MySqlBinlogTransaction> transaction = handleMessage(maybeMessage.orElseThrow());
        if (transaction.isPresent()) {
          return transaction;
        }
      }
    } catch (RuntimeException ex) {
      if (transactionOpen) {
        reset();
        invalidatedFailure = ex;
      }
      throw ex;
    }
  }

  @Override
  public SourceFlowControlSnapshot sourceFlowControlSnapshot() {
    return stream.sourceFlowControlSnapshot();
  }

  public List<TableSchema> currentCapturedSchemas() {
    return List.copyOf(schemasByActualTable.values());
  }

  public void updateCapturedSchema(TableSchema schema) {
    Objects.requireNonNull(schema, "schema");
    schemasByActualTable.put(
        tableKey(schema.tableId().schemaName(), schema.tableId().tableName(), caseInsensitiveTableNames),
        schema);
  }

  @Override
  public void close() throws Exception {
    stream.close();
  }

  private Optional<MySqlBinlogTransaction> handleMessage(MySqlBinlogMessage message)
      throws SQLException {
    if (message instanceof MySqlBinlogMessage.Rotate) {
      return Optional.empty();
    }
    if (message instanceof MySqlBinlogMessage.Gtid gtidMessage) {
      beginGtid(gtidMessage.gtid());
      return Optional.empty();
    }
    if (message instanceof MySqlBinlogMessage.Query queryMessage) {
      return handleQuery(queryMessage);
    }
    if (message instanceof MySqlBinlogMessage.TableMap tableMapMessage) {
      tableContextsById.put(tableMapMessage.tableId(), resolveTableContext(tableMapMessage));
      return Optional.empty();
    }
    if (message instanceof MySqlBinlogMessage.WriteRows writeRowsMessage) {
      openImplicitTransaction(writeRowsMessage.position());
      appendWriteRows(writeRowsMessage);
      return Optional.empty();
    }
    if (message instanceof MySqlBinlogMessage.UpdateRows updateRowsMessage) {
      openImplicitTransaction(updateRowsMessage.position());
      appendUpdateRows(updateRowsMessage);
      return Optional.empty();
    }
    if (message instanceof MySqlBinlogMessage.DeleteRows deleteRowsMessage) {
      openImplicitTransaction(deleteRowsMessage.position());
      appendDeleteRows(deleteRowsMessage);
      return Optional.empty();
    }
    if (message instanceof MySqlBinlogMessage.Commit commitMessage) {
      return commit(commitMessage.transactionId(), commitMessage.position(), commitMessage.eventTimestamp());
    }
    if (message instanceof MySqlBinlogMessage.UnsupportedEvent unsupportedEvent) {
      SourceRequiresFullDumpException failure =
          SourceRequiresFullDumpException.sourceLevel(unsupportedEventReason(unsupportedEvent));
      // Never step over this event, even if a caller reads this session again.
      reset();
      invalidatedFailure = failure;
      throw failure;
    }
    if (message instanceof MySqlBinlogMessage.XaPrepare xaPrepareMessage) {
      return handleXaPrepare(
          XaXid.fromBytes(
              xaPrepareMessage.formatId(), xaPrepareMessage.gtrid(), xaPrepareMessage.bqual()),
          xaPrepareMessage.onePhase(),
          xaPrepareMessage.position(),
          xaPrepareMessage.eventTimestamp());
    }
    throw new IllegalStateException(
        "Unhandled MySQL binlog message type: " + message.getClass().getName());
  }

  private Optional<MySqlBinlogTransaction> handleQuery(MySqlBinlogMessage.Query queryMessage) {
    String commentStrippedSql = stripSqlComments(queryMessage.sql()).trim();
    String normalizedSql = commentStrippedSql.toUpperCase(Locale.ROOT);
    if (normalizedSql.equals("BEGIN")) {
      beginExplicitTransaction(queryMessage.position());
      return Optional.empty();
    }
    if (normalizedSql.equals("COMMIT")) {
      return commit(
          currentTransactionEventId(queryMessage.position()),
          queryMessage.position(),
          queryMessage.eventTimestamp());
    }
    if (normalizedSql.equals("ROLLBACK")) {
      rollback();
      return Optional.empty();
    }
    if (SAVEPOINT_STATEMENT.matcher(normalizedSql).matches()) {
      // Leaves the buffered events of the current transaction untouched.
      return Optional.empty();
    }
    if (ROLLBACK_TO_SAVEPOINT_STATEMENT.matcher(normalizedSql).matches()) {
      throw SourceRequiresFullDumpException.sourceLevel(unsupportedDdlReason(queryMessage));
    }
    Optional<String> xaCommand = matchXaCommand(normalizedSql);
    if (xaCommand.isPresent()) {
      return handleXaQuery(
          xaCommand.orElseThrow(),
          commentStrippedSql,
          queryMessage.position(),
          queryMessage.eventTimestamp());
    }
    if (shouldIgnoreQuery(queryMessage, normalizedSql)) {
      return Optional.empty();
    }
    throw SourceRequiresFullDumpException.sourceLevel(unsupportedDdlReason(queryMessage));
  }

  private static String unsupportedDdlReason(MySqlBinlogMessage.Query queryMessage) {
    return "MySQL binlog session encountered row-state-affecting or schema-affecting DDL that"
        + " DBLog cannot decode (TRUNCATE, ALTER TABLE, DROP TABLE, RENAME TABLE,"
        + " CREATE TABLE, DROP INDEX `PRIMARY`, ROLLBACK TO SAVEPOINT, and DROP DATABASE on the"
        + " captured database fail closed by design -"
        + " spec §18); full dump required. To recover: stop DBLog, verify the target matches the"
        + " current source state or bootstrap the target, "
        + resetPersistedStateRecoveryStep("this DDL")
        + ". sql="
        + queryMessage.sql();
  }

  private static String unsupportedEventReason(MySqlBinlogMessage.UnsupportedEvent event) {
    String eventType = event.eventTypeName();
    String cause;
    String fix;
    switch (eventType) {
      case "TRANSACTION_PAYLOAD" -> {
        cause =
            "a compressed transaction (TRANSACTION_PAYLOAD): binary log transaction compression"
                + " is on (binlog_transaction_compression=ON, globally or in the writing session),"
                + " which the MySQL adapter does not support";
        fix =
            "set binlog_transaction_compression=OFF globally and in every session that turns it"
                + " on";
      }
      case "PARTIAL_UPDATE_ROWS_EVENT" -> {
        cause =
            "a partial JSON update (PARTIAL_UPDATE_ROWS_EVENT): binlog_row_value_options"
                + " contains PARTIAL_JSON (globally or in the writing session), which the MySQL"
                + " adapter does not support";
        fix = "set binlog_row_value_options='' globally and in every session that sets it";
      }
      case "UNKNOWN" -> {
        cause =
            "an event type the binlog client cannot decode (UNKNOWN); on MySQL 8.4+ this is a"
                + " tagged GTID (gtid_next='AUTOMATIC:<tag>' or '<uuid>:<tag>:<n>'), which the"
                + " MySQL adapter does not support";
        fix =
            "stop issuing transactions with tagged GTIDs (startup preflight refuses to start"
                + " while gtid_executed contains one)";
      }
      case "INCIDENT" -> {
        cause =
            "an INCIDENT event: the server recorded that changes may be missing from the binary"
                + " log";
        fix = "resolve the incident on the source";
      }
      case "PRE_GA_WRITE_ROWS", "PRE_GA_UPDATE_ROWS", "PRE_GA_DELETE_ROWS" -> {
        cause = "a pre-GA row event (" + eventType + ") that the MySQL adapter does not decode";
        fix = "use a supported MySQL server version";
      }
      default -> {
        cause =
            "an event the MySQL adapter does not decode ("
                + eventType
                + "; statement-format LOAD DATA events appear when a session overrides"
                + " binlog_format)";
        fix = "make every session write in row format (binlog_format=ROW)";
      }
    }
    return "MySQL binlog session encountered "
        + cause
        + "; skipping it would lose row changes, so full dump required. To recover: "
        + fix
        + ", stop DBLog, verify the target matches the current source state or bootstrap the"
        + " target, "
        + resetPersistedStateRecoveryStep("this event")
        + ". eventType="
        + eventType
        + ", position="
        + event.position();
  }

  private boolean shouldIgnoreQuery(MySqlBinlogMessage.Query queryMessage, String normalizedSql) {
    String databaseName = queryMessage.databaseName();
    if (databaseName == null && normalizedSql.startsWith("SET ")) {
      return true;
    }
    // Defensive fallback: DBLog's own metadata bootstrap DDL reached the binlog because
    // the bootstrap connection could not disable session binary logging (missing
    // SESSION_VARIABLES_ADMIN). The statement's databaseName is typically the user's
    // default schema, not dblog_meta, so the fast path above does not catch it. Match by
    // narrow anchored regex on the backtick-quoted identifiers so we do not collide with
    // user-table names that merely contain "dblog_meta". Warn once so operators know their
    // downstream replicas are observing these statements.
    if (METADATA_BOOTSTRAP_DDL.matcher(normalizedSql).matches()) {
      if (METADATA_BOOTSTRAP_FALLBACK_WARNED.compareAndSet(false, true)) {
        log.warn(
            "DBLog metadata bootstrap DDL observed in binlog (source={}, run={}, database={}):"
                + " the bootstrap connection could not disable session binary logging; grant"
                + " SESSION_VARIABLES_ADMIN (MySQL 8+) or SUPER (5.7) to the DBLog user so"
                + " these statements stop propagating to downstream replicas. DBLog will"
                + " continue to skip them on this session. sql={}",
            sourceId,
            currentRunId,
            databaseName,
            queryMessage.sql());
      }
      return true;
    }
    if (isRelevantRowOrSchemaAffectingDdl(queryMessage, normalizedSql)) {
      return false;
    }
    // A statement with no default database (for example CREATE TABLE otherdb.x issued before any
    // USE) is treated like one on an uncaptured database: it is ignored unless it names a
    // captured table.
    if (databaseName == null || !isRelevantDatabase(databaseName)) {
      if (!BENIGN_ADMIN_DDL.matcher(normalizedSql).matches()
          && mentionsRelevantTable(normalizedSql)) {
        return false;
      }
      return true;
    }
    // DBLog's own metadata DML may run with the session's default database set to dblog_meta.
    // Only the exact watermark/heartbeat mutation shapes are safe to ignore; arbitrary DDL in
    // that default database must still fail closed.
    if (databaseName != null
        && WatermarkMetadata.SCHEMA_NAME.equalsIgnoreCase(databaseName)
        && METADATA_DML.matcher(normalizedSql).matches()) {
      return true;
    }
    if (BENIGN_ADMIN_DDL.matcher(normalizedSql).matches()) {
      if (BENIGN_ADMIN_DDL_WARNED.compareAndSet(false, true)) {
        log.warn(
            "DBLog observed administrative DDL in the binlog and is skipping it (source={},"
                + " run={}, database={}): families such as GRANT/REVOKE, CREATE/DROP USER,"
                + " stored routines/triggers/views/events, CREATE/DROP INDEX, ANALYZE/OPTIMIZE,"
                + " FLUSH, SET, and RESET do not change captured row state or the column-surface"
                + " fingerprint, so DBLog forwards nothing for them. Row-state- or"
                + " schema-affecting DDL (TRUNCATE, ALTER/RENAME/DROP/CREATE TABLE, DROP DATABASE)"
                + " still fails closed. sql={}",
            sourceId,
            currentRunId,
            databaseName,
            queryMessage.sql());
      }
      return true;
    }
    return false;
  }

  private boolean isRelevantRowOrSchemaAffectingDdl(
      MySqlBinlogMessage.Query queryMessage, String normalizedSql) {
    if (!ROW_OR_SCHEMA_AFFECTING_DDL.matcher(normalizedSql).matches()) {
      return false;
    }
    Matcher dropDatabase = DROP_DATABASE_DDL.matcher(normalizedSql);
    if (dropDatabase.matches()) {
      String targetDatabase = extractLeadingSqlIdentifier(dropDatabase.group(1));
      if (targetDatabase != null && isRelevantDatabase(targetDatabase)) {
        return true;
      }
      String databaseName = queryMessage.databaseName();
      return databaseName != null && isRelevantDatabase(databaseName);
    }
    String databaseName = queryMessage.databaseName();
    if (databaseName != null && isRelevantDatabase(databaseName)) {
      return true;
    }
    return mentionsRelevantTable(normalizedSql);
  }

  /**
   * Strips standard SQL block comments, double-dash line comments, and hash line comments outside
   * quoted literals and identifiers, and unwraps MySQL executable conditional comments (versioned
   * bang-comments) so commented DDL cannot bypass fail-closed guards and commented benign admin
   * statements are still recognized.
   */
  private static String stripSqlComments(String sql) {
    int length = sql.length();
    StringBuilder out = new StringBuilder(length);
    boolean inExecutableComment = false;
    boolean seenNonWhitespaceToken = false;
    int index = 0;
    while (index < length) {
      char ch = sql.charAt(index);
      if (ch == '\'' || ch == '"' || ch == '`') {
        seenNonWhitespaceToken = true;
        index = copyQuotedSegment(sql, index, ch, out);
        continue;
      }
      if (inExecutableComment
          && ch == '*'
          && index + 1 < length
          && sql.charAt(index + 1) == '/') {
        inExecutableComment = false;
        out.append(' ');
        index += 2;
        continue;
      }
      if (ch == '/' && index + 1 < length && sql.charAt(index + 1) == '*') {
        if (index + 2 < length && sql.charAt(index + 2) == '!') {
          int cursor = index + 3;
          while (cursor < length && Character.isDigit(sql.charAt(cursor))) {
            cursor++;
          }
          inExecutableComment = true;
          out.append(' ');
          index = cursor;
          continue;
        }
        int closeIndex = sql.indexOf("*/", index + 2);
        if (closeIndex < 0) {
          out.append(sql, index, length);
          break;
        }
        out.append(' ');
        index = closeIndex + 2;
        continue;
      }
      if (ch == '#') {
        index = skipToLineEnd(sql, index + 1);
        out.append(' ');
        continue;
      }
      if (ch == '-' && index + 1 < length && sql.charAt(index + 1) == '-') {
        boolean isLineComment =
            !seenNonWhitespaceToken
                || index + 2 == length
                || Character.isWhitespace(sql.charAt(index + 2))
                || Character.isISOControl(sql.charAt(index + 2));
        if (isLineComment) {
          index = skipToLineEnd(sql, index + 2);
          out.append(' ');
          continue;
        }
      }
      if (!Character.isWhitespace(ch)) {
        seenNonWhitespaceToken = true;
      }
      out.append(ch);
      index++;
    }
    return out.toString();
  }

  private static int copyQuotedSegment(String sql, int startIndex, char quote, StringBuilder out) {
    int length = sql.length();
    out.append(quote);
    int index = startIndex + 1;
    boolean supportsBackslashEscape = quote != '`';
    while (index < length) {
      char ch = sql.charAt(index);
      out.append(ch);
      if (supportsBackslashEscape && ch == '\\' && index + 1 < length) {
        out.append(sql.charAt(index + 1));
        index += 2;
        continue;
      }
      if (ch == quote) {
        if (index + 1 < length && sql.charAt(index + 1) == quote) {
          out.append(quote);
          index += 2;
          continue;
        }
        return index + 1;
      }
      index++;
    }
    return length;
  }

  private static int skipToLineEnd(String sql, int startIndex) {
    int index = startIndex;
    int length = sql.length();
    while (index < length && sql.charAt(index) != '\n' && sql.charAt(index) != '\r') {
      index++;
    }
    return index;
  }

  private static String extractLeadingSqlIdentifier(String fragment) {
    String trimmed = fragment.trim();
    if (trimmed.isEmpty()) {
      return null;
    }
    char first = trimmed.charAt(0);
    if (first == '`' || first == '"') {
      StringBuilder identifier = new StringBuilder();
      int index = 1;
      while (index < trimmed.length()) {
        char ch = trimmed.charAt(index);
        if (ch == first) {
          if (index + 1 < trimmed.length() && trimmed.charAt(index + 1) == first) {
            identifier.append(first);
            index += 2;
            continue;
          }
          return identifier.isEmpty() ? null : identifier.toString();
        }
        identifier.append(ch);
        index++;
      }
      return identifier.isEmpty() ? null : identifier.toString();
    }
    int end = 0;
    while (end < trimmed.length()) {
      char ch = trimmed.charAt(end);
      if (Character.isWhitespace(ch) || ch == ';') {
        break;
      }
      end++;
    }
    return end == 0 ? null : trimmed.substring(0, end);
  }

  private boolean mentionsRelevantTable(String normalizedSql) {
    // Replace backticks and ANSI_QUOTES double quotes with spaces so no-space quoted syntax
    // such as TRUNCATE`appdb`.`widgets` preserves word boundaries around the database name.
    String sqlWithoutQuotes = normalizedSql.replace('`', ' ').replace('"', ' ');
    for (TableKey key : schemasByActualTable.keySet()) {
      if (containsQualifiedTableReference(sqlWithoutQuotes, key.databaseName(), key.tableName())) {
        return true;
      }
    }
    return containsQualifiedTableReference(
            sqlWithoutQuotes, WatermarkMetadata.SCHEMA_NAME, WatermarkMetadata.TABLE_NAME)
        || containsQualifiedTableReference(
            sqlWithoutQuotes, HeartbeatMetadata.SCHEMA_NAME, HeartbeatMetadata.TABLE_NAME);
  }

  private static boolean containsQualifiedTableReference(
      String normalizedSqlWithoutTicks, String databaseName, String tableName) {
    String reference =
        "(?<![A-Z0-9_])"
            + Pattern.quote(databaseName.toUpperCase(java.util.Locale.ROOT))
            + "\\s*\\.\\s*"
            + Pattern.quote(tableName.toUpperCase(java.util.Locale.ROOT))
            + "(?![A-Z0-9_])";
    return Pattern.compile(reference).matcher(normalizedSqlWithoutTicks).find();
  }

  private boolean isRelevantDatabase(String databaseName) {
    if (WatermarkMetadata.SCHEMA_NAME.equalsIgnoreCase(databaseName)) {
      return true;
    }
    for (TableKey key : schemasByActualTable.keySet()) {
      if (key.databaseName().equalsIgnoreCase(databaseName)) {
        return true;
      }
    }
    return false;
  }

  private void appendWriteRows(MySqlBinlogMessage.WriteRows rowMessage) {
    TableContext context = resolveMappedContext(rowMessage.tableId());
    if (context.kind() == TableContextKind.IGNORED) {
      return;
    }
    BitSet includedColumns = rowMessage.includedColumns();
    for (Object[] rowValues : rowMessage.rows()) {
      currentEvents.addAll(
          decodeWriteRow(context, rowValues, includedColumns, rowMessage.position()));
    }
  }

  private void appendUpdateRows(MySqlBinlogMessage.UpdateRows rowMessage) {
    TableContext context = resolveMappedContext(rowMessage.tableId());
    if (context.kind() == TableContextKind.IGNORED) {
      return;
    }
    BitSet includedColumnsBefore = rowMessage.includedColumnsBeforeUpdate();
    BitSet includedColumnsAfter = rowMessage.includedColumns();
    for (MySqlBinlogMessage.RowChange rowChange : rowMessage.rows()) {
      currentEvents.addAll(
          decodeUpdateRow(
              context,
              rowChange,
              includedColumnsBefore,
              includedColumnsAfter,
              rowMessage.position()));
    }
  }

  private void appendDeleteRows(MySqlBinlogMessage.DeleteRows rowMessage) {
    TableContext context = resolveMappedContext(rowMessage.tableId());
    if (context.kind() == TableContextKind.IGNORED) {
      return;
    }
    if (context.kind() != TableContextKind.USER) {
      throw SourceSchemaUncertaintyException.forTable(
          context.tableId(),
          "MySQL metadata tables must not emit DELETE events: "
              + context.tableId().displayName());
    }
    BitSet includedColumns = rowMessage.includedColumns();
    for (Object[] rowValues : rowMessage.rows()) {
      DecodedUserRow beforeRow = decodeUserRow(context, rowValues, includedColumns);
      currentEvents.add(
          new ChangeEvent(
              context.tableId(),
              OperationType.DELETE,
              CaptureOrigin.LOG,
              beforeRow.primaryKey(),
              beforeRow.row(),
              null,
              rowMessage.position(),
              currentTransactionEventId(rowMessage.position()),
              null,
              beforeRow.primaryKeyHash()));
    }
  }

  private List<ChangeEvent> decodeWriteRow(
      TableContext context,
      Object[] rowValues,
      BitSet includedColumns,
      MySqlSourcePosition checkpointPosition) {
    if (context.kind() == TableContextKind.WATERMARK) {
      requireFullMetadataRowImage(context, rowValues, includedColumns);
      Optional<ChangeEvent> decoded = decodeWatermarkWrite(rowValues, checkpointPosition);
      return decoded.map(List::of).orElseGet(List::of);
    }
    if (context.kind() == TableContextKind.HEARTBEAT) {
      requireFullMetadataRowImage(context, rowValues, includedColumns);
      Optional<ChangeEvent> decoded = decodeHeartbeatWrite(rowValues, checkpointPosition);
      return decoded.map(List::of).orElseGet(List::of);
    }
    DecodedUserRow afterRow = decodeUserRow(context, rowValues, includedColumns);
    return List.of(
        new ChangeEvent(
            context.tableId(),
            OperationType.INSERT,
            CaptureOrigin.LOG,
            afterRow.primaryKey(),
            null,
            afterRow.row(),
            checkpointPosition,
            currentTransactionEventId(checkpointPosition),
            null,
            afterRow.primaryKeyHash()));
  }

  private List<ChangeEvent> decodeUpdateRow(
      TableContext context,
      MySqlBinlogMessage.RowChange rowChange,
      BitSet includedColumnsBefore,
      BitSet includedColumnsAfter,
      MySqlSourcePosition checkpointPosition) {
    if (context.kind() == TableContextKind.WATERMARK) {
      requireFullMetadataRowImage(context, rowChange.beforeValues(), includedColumnsBefore);
      requireFullMetadataRowImage(context, rowChange.afterValues(), includedColumnsAfter);
      Optional<ChangeEvent> decoded = decodeWatermarkUpdate(rowChange, checkpointPosition);
      return decoded.map(List::of).orElseGet(List::of);
    }
    if (context.kind() == TableContextKind.HEARTBEAT) {
      requireFullMetadataRowImage(context, rowChange.beforeValues(), includedColumnsBefore);
      requireFullMetadataRowImage(context, rowChange.afterValues(), includedColumnsAfter);
      Optional<ChangeEvent> decoded = decodeHeartbeatUpdate(rowChange, checkpointPosition);
      return decoded.map(List::of).orElseGet(List::of);
    }
    DecodedUserRow beforeRow =
        decodeUserRow(context, rowChange.beforeValues(), includedColumnsBefore);
    DecodedUserRow afterRow = decodeUserRow(context, rowChange.afterValues(), includedColumnsAfter);
    boolean samePrimaryKey =
        beforeRow.primaryKeyHash() != null && afterRow.primaryKeyHash() != null
            ? beforeRow.primaryKeyHash().equals(afterRow.primaryKeyHash())
            : beforeRow.primaryKey().equals(afterRow.primaryKey());
    if (!samePrimaryKey) {
      throw SourceRequiresFullDumpException.forTable(
          context.tableId(), primaryKeyUpdateRequiresFullDumpReason(context.tableId()));
    }
    return List.of(
        new ChangeEvent(
            context.tableId(),
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            beforeRow.primaryKey(),
            beforeRow.row(),
            afterRow.row(),
            checkpointPosition,
            currentTransactionEventId(checkpointPosition),
            null,
            afterRow.primaryKeyHash()));
  }

  private Optional<ChangeEvent> decodeWatermarkWrite(
      Object[] rowValues, MySqlSourcePosition checkpointPosition) {
    ImmutableRowImage afterRow =
        decodeWatermarkMetadataRow(rowValues);
    if (isBootstrapWatermarkRow(afterRow)) {
      return Optional.empty();
    }
    if (afterRow.get(WatermarkMetadata.TOKEN_COLUMN) == null) {
      throw SourceSchemaUncertaintyException.forTable(
          watermarkTableId, "MySQL watermark metadata row is missing a non-blank token value");
    }
    if (!currentRunId.equals(afterRow.get(WatermarkMetadata.RUN_ID_COLUMN))) {
      return Optional.empty();
    }
    return Optional.of(
        new ChangeEvent(
            watermarkTableId,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            MySqlMetadataRows.metadataPrimaryKey(),
            null,
            afterRow,
            checkpointPosition,
            currentTransactionEventId(checkpointPosition),
            null));
  }

  private Optional<ChangeEvent> decodeWatermarkUpdate(
      MySqlBinlogMessage.RowChange rowChange, MySqlSourcePosition checkpointPosition) {
    ImmutableRowImage beforeRow =
        decodeWatermarkMetadataRow(rowChange.beforeValues());
    ImmutableRowImage afterRow =
        decodeWatermarkMetadataRow(rowChange.afterValues());
    if (afterRow.get(WatermarkMetadata.TOKEN_COLUMN) == null) {
      throw SourceSchemaUncertaintyException.forTable(
          watermarkTableId, "MySQL watermark metadata row is missing a non-blank token value");
    }
    if (!currentRunId.equals(afterRow.get(WatermarkMetadata.RUN_ID_COLUMN))) {
      return Optional.empty();
    }
    return Optional.of(
        new ChangeEvent(
            watermarkTableId,
            OperationType.WATERMARK,
            CaptureOrigin.LOG,
            MySqlMetadataRows.metadataPrimaryKey(),
            beforeRow,
            afterRow,
            checkpointPosition,
            currentTransactionEventId(checkpointPosition),
            null));
  }

  private Optional<ChangeEvent> decodeHeartbeatWrite(
      Object[] rowValues, MySqlSourcePosition checkpointPosition) {
    ImmutableRowImage afterRow =
        decodeHeartbeatMetadataRow(rowValues);
    if (isBootstrapHeartbeatRow(afterRow)) {
      return Optional.empty();
    }
    if (afterRow.get(HeartbeatMetadata.TIMESTAMP_COLUMN) == null) {
      throw SourceSchemaUncertaintyException.forTable(
          heartbeatTableId,
          "MySQL heartbeat metadata row is missing a non-blank heartbeat timestamp");
    }
    if (!shouldSurfaceHeartbeat(afterRow)) {
      return Optional.empty();
    }
    return Optional.of(
        new ChangeEvent(
            heartbeatTableId,
            OperationType.HEARTBEAT,
            CaptureOrigin.LOG,
            MySqlMetadataRows.metadataPrimaryKey(),
            null,
            afterRow,
            checkpointPosition,
            currentTransactionEventId(checkpointPosition),
            null));
  }

  private Optional<ChangeEvent> decodeHeartbeatUpdate(
      MySqlBinlogMessage.RowChange rowChange, MySqlSourcePosition checkpointPosition) {
    ImmutableRowImage beforeRow =
        decodeHeartbeatMetadataRow(rowChange.beforeValues());
    ImmutableRowImage afterRow =
        decodeHeartbeatMetadataRow(rowChange.afterValues());
    if (afterRow.get(HeartbeatMetadata.TIMESTAMP_COLUMN) == null) {
      throw SourceSchemaUncertaintyException.forTable(
          heartbeatTableId,
          "MySQL heartbeat metadata row is missing a non-blank heartbeat timestamp");
    }
    if (!shouldSurfaceHeartbeat(afterRow)) {
      return Optional.empty();
    }
    return Optional.of(
        new ChangeEvent(
            heartbeatTableId,
            OperationType.HEARTBEAT,
            CaptureOrigin.LOG,
            MySqlMetadataRows.metadataPrimaryKey(),
            beforeRow,
            afterRow,
            checkpointPosition,
            currentTransactionEventId(checkpointPosition),
            null));
  }

  private boolean shouldSurfaceHeartbeat(
      ImmutableRowImage afterRow) {
    String observedRunId = stringValue(afterRow.get(HeartbeatMetadata.RUN_ID_COLUMN));
    String observedSourceStreamId =
        stringValue(afterRow.get(HeartbeatMetadata.SOURCE_STREAM_ID_COLUMN));
    if (currentRunId.equals(observedRunId)) {
      if (observedSourceStreamId != null
          && !currentSourceStreamId.equals(observedSourceStreamId)) {
        throw SourceSchemaUncertaintyException.forTable(
            heartbeatTableId,
            "MySQL observed its own heartbeat run_id on an unexpected source stream. runId="
                + currentRunId
                + " expectedStreamId="
                + currentSourceStreamId
                + " observedStreamId="
                + observedSourceStreamId);
      }
      ownHeartbeatObserved = true;
      return true;
    }
    if (ownHeartbeatObserved
        && observedSourceStreamId != null
        && currentSourceStreamId.equals(observedSourceStreamId)) {
      throw SourceSchemaUncertaintyException.forTable(
          heartbeatTableId,
          "MySQL detected another DBLog run writing heartbeats on the same source stream after confirming its own heartbeat. currentRunId="
              + currentRunId
              + " foreignRunId="
              + observedRunId
              + " sourceStreamId="
              + currentSourceStreamId);
    }
    return false;
  }

  private ImmutableRowImage
      decodeWatermarkMetadataRow(Object[] rowValues) {
    try {
      return MySqlMetadataRows.watermarkRow(rowValues, "MySQL", false);
    } catch (IllegalStateException ex) {
      throw SourceSchemaUncertaintyException.forTable(watermarkTableId, ex.getMessage(), ex);
    }
  }

  private ImmutableRowImage
      decodeHeartbeatMetadataRow(Object[] rowValues) {
    try {
      return MySqlMetadataRows.heartbeatRow(rowValues, "MySQL", false);
    } catch (IllegalStateException ex) {
      throw SourceSchemaUncertaintyException.forTable(heartbeatTableId, ex.getMessage(), ex);
    }
  }

  private static boolean isBootstrapHeartbeatRow(
      ImmutableRowImage row) {
    return row.get(HeartbeatMetadata.RUN_ID_COLUMN) == null
        && row.get(HeartbeatMetadata.SOURCE_STREAM_ID_COLUMN) == null
        && row.get(HeartbeatMetadata.TIMESTAMP_COLUMN) == null;
  }

  private static boolean isBootstrapWatermarkRow(
      ImmutableRowImage row) {
    return row.get(WatermarkMetadata.RUN_ID_COLUMN) == null
        && row.get(WatermarkMetadata.TOKEN_COLUMN) == null;
  }

  private static void requireFullMetadataRowImage(
      TableContext context, Object[] rowValues, BitSet includedColumns) {
    Objects.requireNonNull(rowValues, "rowValues");
    if (includedColumns == null) {
      return;
    }
    int firstMissingColumn = includedColumns.nextClearBit(0);
    if (firstMissingColumn < context.tableColumnCount()) {
      throw SourceRequiresFullDumpException.sourceLevel(
          partialRowImageRequiresFullDumpReason(
              context,
              includedColumns,
              rowValues.length,
              "metadata row omitted column index " + firstMissingColumn));
    }
    if (includedColumns.cardinality() != rowValues.length) {
      throw SourceRequiresFullDumpException.sourceLevel(
          partialRowImageRequiresFullDumpReason(
              context,
              includedColumns,
              rowValues.length,
              "metadata row includedColumns cardinality "
                  + includedColumns.cardinality()
                  + " does not match rowValues length "
                  + rowValues.length));
    }
  }

  private DecodedUserRow decodeUserRow(
      TableContext context, Object[] rowValues, BitSet includedColumns) {
    Objects.requireNonNull(rowValues, "rowValues");
    if (includedColumns != null) {
      for (UserColumnPlan plan : context.userColumnPlans()) {
        if (!includedColumns.get(plan.tupleIndex())) {
          throw SourceRequiresFullDumpException.forTable(
              context.tableId(),
              partialRowImageRequiresFullDumpReason(
                  context,
                  includedColumns,
                  rowValues.length,
                  "missing selected column "
                      + plan.columnName()
                      + " at index "
                      + plan.tupleIndex()));
        }
      }
      int firstMissingColumn = includedColumns.nextClearBit(0);
      if (firstMissingColumn < context.requiredTupleWidth()
          || firstMissingColumn < context.tableColumnCount()) {
        throw SourceRequiresFullDumpException.forTable(
            context.tableId(),
            partialRowImageRequiresFullDumpReason(
                context,
                includedColumns,
                rowValues.length,
                "omitted column index " + firstMissingColumn));
      }
      if (includedColumns.cardinality() != rowValues.length) {
        throw SourceRequiresFullDumpException.forTable(
            context.tableId(),
            partialRowImageRequiresFullDumpReason(
                context,
                includedColumns,
                rowValues.length,
                "includedColumns cardinality "
                    + includedColumns.cardinality()
                    + " does not match rowValues length "
                    + rowValues.length));
      }
    }
    if (rowValues.length < context.requiredTupleWidth()) {
      throw SourceRequiresFullDumpException.forTable(
          context.tableId(), rowTupleRequiresFullDumpReason(context, rowValues.length));
    }
    Object[] row = new Object[context.rowLayout().size()];
    Object[] primaryKey = new Object[context.primaryKeyLayout().size()];
    List<UserColumnPlan> decodePlan = context.userColumnPlans();
    for (UserColumnPlan plan : decodePlan) {
      Object normalizedValue = plan.decoder().decode(rowValues[plan.tupleIndex()]);
      if (normalizedValue == SKIP_DECODED_VALUE) {
        continue;
      }
      if (plan.rowIndex() >= 0) {
        row[plan.rowIndex()] = normalizedValue;
      }
      if (plan.primaryKeyIndex() >= 0) {
        primaryKey[plan.primaryKeyIndex()] = normalizedValue;
      }
    }
    ImmutableRowImage primaryKeyImage =
        ImmutableRowImage.ofLayout(
            context.primaryKeyLayout(), primaryKey);
    PrimaryKeyHash primaryKeyHash =
        context.schema().primaryKeyHashFor(primaryKeyImage);
    return new DecodedUserRow(
        primaryKeyImage,
        ImmutableRowImage.ofLayout(context.rowLayout(), row),
        primaryKeyHash);
  }

  private TableContext resolveMappedContext(long tableId) {
    TableContext context = tableContextsById.get(tableId);
    if (context == null) {
      throw new IllegalStateException(
          "MySQL row event arrived before a matching TABLE_MAP event for tableId=" + tableId);
    }
    return context;
  }

  private TableContext resolveTableContext(MySqlBinlogMessage.TableMap tableMap) {
    if (WatermarkMetadata.SCHEMA_NAME.equalsIgnoreCase(tableMap.databaseName())
        && WatermarkMetadata.TABLE_NAME.equalsIgnoreCase(tableMap.tableName())) {
      int columnCount =
          tableMap.columnTypes() != null ? Math.max(3, tableMap.columnTypes().length) : 3;
      return new TableContext(
          TableContextKind.WATERMARK, watermarkTableId, null, null, null, List.of(), 3, columnCount);
    }
    if (HeartbeatMetadata.SCHEMA_NAME.equalsIgnoreCase(tableMap.databaseName())
        && HeartbeatMetadata.TABLE_NAME.equalsIgnoreCase(tableMap.tableName())) {
      int columnCount =
          tableMap.columnTypes() != null ? Math.max(4, tableMap.columnTypes().length) : 4;
      return new TableContext(
          TableContextKind.HEARTBEAT, heartbeatTableId, null, null, null, List.of(), 4, columnCount);
    }
    TableKey key =
        tableKey(tableMap.databaseName(), tableMap.tableName(), caseInsensitiveTableNames);
    TableSchema schema = schemasByActualTable.get(key);
    if (schema == null) {
      return new TableContext(TableContextKind.IGNORED, null, null, null, null, List.of(), 0, 0);
    }
    List<String> columnNames =
        tableMap.columnNames().isEmpty()
            ? schema.columns().stream().map(ColumnDefinition::name).toList()
            : tableMap.columnNames();
    return userTableContext(schema, tableMap, columnNames);
  }

  private static TableContext userTableContext(
      TableSchema schema, MySqlBinlogMessage.TableMap tableMap, List<String> columnNames) {
    List<String> primaryKeyColumnNames =
        schema.primaryKeyDefinitions().stream()
            .map(ColumnDefinition::name)
            .toList();
    Map<String, Integer> primaryKeyIndexByName = indexByName(primaryKeyColumnNames);
    Map<String, Integer> tupleIndexByName = indexByName(columnNames);
    TableMapColumnMetadata columnMetadata =
        resolveTableMapColumnMetadata(schema, tableMap, columnNames);
    List<UserColumnPlan> plans = new ArrayList<>(schema.selectedColumns().size());
    List<String> rowColumnNames = new ArrayList<>();
    int requiredTupleWidth = 0;
    for (ColumnDefinition definition :
        schema.selectedColumns()) {
      Integer tupleIndex = tupleIndexByName.get(definition.name());
      if (tupleIndex == null) {
        throw SourceRequiresFullDumpException.forTable(
            schema.tableId(),
            tableMapColumnsRequireFullDumpReason(schema, definition.name(), columnNames));
      }
      requiredTupleWidth = Math.max(requiredTupleWidth, tupleIndex + 1);
      int rowIndex = rowColumnNames.size();
      rowColumnNames.add(definition.name());
      Integer indexedPrimaryKey = primaryKeyIndexByName.get(definition.name());
      int primaryKeyIndex = indexedPrimaryKey == null ? -1 : indexedPrimaryKey;
      plans.add(
          new UserColumnPlan(
              definition.name(),
              tupleIndex,
              rowIndex,
              primaryKeyIndex,
              decoderFor(schema.tableId(), definition, columnMetadata, tupleIndex)));
    }
    int tableColumnCount =
        tableMap.columnTypes() != null
            ? Math.max(tableMap.columnTypes().length, requiredTupleWidth)
            : Math.max(columnNames.size(), requiredTupleWidth);
    return new TableContext(
        TableContextKind.USER,
        schema.tableId(),
        schema,
        RowLayout.forColumns(List.copyOf(rowColumnNames)),
        RowLayout.forColumns(primaryKeyColumnNames),
        List.copyOf(plans),
        requiredTupleWidth,
        tableColumnCount);
  }

  private static String tableMapColumnsRequireFullDumpReason(
      TableSchema schema, String missingColumn, List<String> tableMapColumnNames) {
    return "MySQL table-map columns do not match the known selected-column schema for "
        + schema.tableId().displayName()
        + ": missing "
        + missingColumn
        + "; full dump required. This check runs as a runtime guard when TABLE_MAP metadata changes"
        + " after the startup preflight. To recover: verify the source schema and target state,"
        + " "
        + resetPersistedStateRecoveryStep("this table-map metadata")
        + ". observedTableMapColumns="
        + tableMapColumnNames;
  }

  private static String partialRowImageRequiresFullDumpReason(
      TableContext context, BitSet includedColumns, int observedTupleWidth, String detail) {
    return "MySQL row event for "
        + context.tableId().displayName()
        + " carried a partial includedColumns bitmap ("
        + detail
        + ", includedColumns="
        + includedColumns
        + ", observedTupleWidth="
        + observedTupleWidth
        + ", expectedColumnCount="
        + context.tableColumnCount()
        + "); full dump required. DBLog requires binlog_row_image=FULL so column positions cannot"
        + " shift at runtime. To recover: restore binlog_row_image=FULL on the source, verify the"
        + " target matches the current source state or bootstrap the target, "
        + resetPersistedStateRecoveryStep("this partial row image")
        + ".";
  }

  private static String rowTupleRequiresFullDumpReason(
      TableContext context, int observedTupleWidth) {
    return "MySQL row tuple for "
        + context.tableId().displayName()
        + " is shorter than the selected-column shape from TABLE_MAP: observedTupleWidth="
        + observedTupleWidth
        + " requiredTupleWidth="
        + context.requiredTupleWidth()
        + "; full dump required. This indicates the live row image no longer matches the"
        + " selected-column schema DBLog is decoding. To recover: verify the source schema and"
        + " target state, "
        + resetPersistedStateRecoveryStep("this row tuple")
        + ".";
  }

  private static String primaryKeyUpdateRequiresFullDumpReason(TableId tableId) {
    return "Primary-key update observed for "
        + tableId.displayName()
        + "; primary-key update is unsupported in the current MySQL live session; full dump"
        + " required. DBLog represents UPDATE as a mutation of one stable row identity, so an"
        + " identity-changing update cannot be forwarded safely. To recover: stop DBLog, verify"
        + " the target matches the current source state or bootstrap the target, "
        + resetPersistedStateRecoveryStep("this primary-key update")
        + ".";
  }

  private static String resetPersistedStateRecoveryStep(String replayBoundary) {
    return "reset the persisted runtime state/checkpoint for this source (dblog.runtime.state-path"
        + " is an H2 file prefix; remove <state-path>.mv.db and any"
        + " <state-path>.trace.db/<state-path>.lock.db files, or use a new state path) so"
        + " restart does not resume before "
        + replayBoundary
        + ", then restart with that reset state and submit a fresh ALL_TABLES dump";
  }

  private static Map<String, Integer> indexByName(List<String> columnNames) {
    LinkedHashMap<String, Integer> indexed = new LinkedHashMap<>();
    for (int index = 0; index < columnNames.size(); index++) {
      indexed.put(columnNames.get(index), index);
    }
    return Map.copyOf(indexed);
  }

  private Optional<MySqlBinlogTransaction> commit(
      String commitTransactionId,
      MySqlSourcePosition checkpointPosition,
      Instant commitTimestamp) {
    Objects.requireNonNull(commitTransactionId, "commitTransactionId");
    Objects.requireNonNull(checkpointPosition, "checkpointPosition");
    Objects.requireNonNull(commitTimestamp, "commitTimestamp");
    if (!transactionOpen && currentEvents.isEmpty() && currentGtid == null && currentSyntheticTransactionId == null) {
      return Optional.empty();
    }
    if (currentEvents.isEmpty()) {
      reset();
      return Optional.empty();
    }
    String transactionId =
        currentGtid != null
            ? currentGtid
            : currentSyntheticTransactionId != null ? currentSyntheticTransactionId : commitTransactionId;
    MySqlBinlogTransaction transaction =
        new MySqlBinlogTransaction(
            transactionId,
            currentGtid,
            checkpointPosition,
            commitTimestamp,
            currentEvents);
    reset();
    return Optional.of(transaction);
  }

  private void beginGtid(String gtid) {
    if (transactionOpen && !currentEvents.isEmpty()) {
      throw new IllegalStateException(
          "MySQL GTID event arrived before the previous relevant transaction committed");
    }
    transactionOpen = true;
    currentGtid = gtid;
    currentSyntheticTransactionId = gtid;
  }

  private void beginExplicitTransaction(MySqlSourcePosition position) {
    transactionOpen = true;
    if (currentSyntheticTransactionId == null) {
      currentSyntheticTransactionId = syntheticTransactionId(position);
    }
  }

  private void openImplicitTransaction(MySqlSourcePosition position) {
    transactionOpen = true;
    if (currentSyntheticTransactionId == null) {
      currentSyntheticTransactionId = syntheticTransactionId(position);
    }
  }

  private String currentTransactionEventId(MySqlSourcePosition position) {
    if (currentGtid != null) {
      return currentGtid;
    }
    if (currentSyntheticTransactionId != null) {
      return currentSyntheticTransactionId;
    }
    return syntheticTransactionId(position);
  }

  private String syntheticTransactionId(MySqlSourcePosition position) {
    return "mysql-tx@" + position.displayValue();
  }

  private void rollback() {
    reset();
  }

  private void reset() {
    currentEvents.clear();
    currentXaXid = null;
    currentGtid = null;
    currentSyntheticTransactionId = null;
    transactionOpen = false;
  }

  private static Optional<String> matchXaCommand(String normalizedSql) {
    if (!normalizedSql.startsWith("XA")) {
      return Optional.empty();
    }
    int pos = 2;
    if (pos >= normalizedSql.length() || !Character.isWhitespace(normalizedSql.charAt(pos))) {
      return Optional.empty();
    }
    while (pos < normalizedSql.length() && Character.isWhitespace(normalizedSql.charAt(pos))) {
      pos++;
    }
    int verbStart = pos;
    while (pos < normalizedSql.length() && Character.isLetter(normalizedSql.charAt(pos))) {
      pos++;
    }
    String verb = normalizedSql.substring(verbStart, pos);
    return switch (verb) {
      case "START", "BEGIN", "END", "PREPARE", "COMMIT", "ROLLBACK" -> Optional.of(verb);
      default -> Optional.empty();
    };
  }

  private Optional<MySqlBinlogTransaction> handleXaQuery(
      String xaVerb,
      String commentStrippedSql,
      MySqlSourcePosition position,
      Instant eventTimestamp) {
    ParsedXaStatement parsed = parseXaStatement(commentStrippedSql);
    return switch (xaVerb) {
      case "START", "BEGIN" -> {
        beginXaTransaction(parsed.xid(), position);
        yield Optional.empty();
      }
      case "END" -> {
        endXaTransaction(parsed.xid());
        yield Optional.empty();
      }
      case "PREPARE" -> handleXaPrepare(parsed.xid(), false, position, eventTimestamp);
      case "COMMIT" -> commitXaTransaction(parsed.xid(), parsed.onePhase(), position, eventTimestamp);
      case "ROLLBACK" -> {
        rollbackXaTransaction(parsed.xid());
        yield Optional.empty();
      }
      default -> throw new IllegalStateException("Unsupported MySQL XA verb: " + xaVerb);
    };
  }

  private void beginXaTransaction(XaXid xid, MySqlSourcePosition position) {
    if ((transactionOpen && !currentEvents.isEmpty() && !xid.equals(currentXaXid))
        || (currentXaXid != null && !currentXaXid.equals(xid))) {
      throw new IllegalStateException(
          "MySQL XA START arrived before the previous active transaction finished: "
              + (currentXaXid != null ? currentXaXid : "non-XA")
              + " vs "
              + xid);
    }
    beginExplicitTransaction(position);
    currentXaXid = xid;
  }

  private void endXaTransaction(XaXid xid) {
    if (currentXaXid == null) {
      reset();
      throw SourceRequiresFullDumpException.sourceLevel(
          "MySQL binlog session observed XA END for XID ("
              + xid
              + ") without a preceding XA START on this stream; full dump required because"
              + " partial XA row changes cannot be reconstructed safely. To recover: stop DBLog,"
              + " verify the target matches the current source state or bootstrap the target, "
              + resetPersistedStateRecoveryStep("this mid-stream XA END")
              + ".");
    }
    if (!currentXaXid.equals(xid)) {
      throw new IllegalStateException(
          "MySQL XA END XID does not match active XA transaction: expected="
              + currentXaXid
              + " actual="
              + xid);
    }
  }

  private Optional<MySqlBinlogTransaction> handleXaPrepare(
      XaXid xid,
      boolean onePhase,
      MySqlSourcePosition position,
      Instant eventTimestamp) {
    if (currentXaXid == null) {
      reset();
      throw SourceRequiresFullDumpException.sourceLevel(
          "MySQL binlog session observed XA PREPARE"
              + (onePhase ? " (ONE PHASE)" : "")
              + " for XID ("
              + xid
              + ") without a preceding XA START on this stream; full dump required because"
              + " partial XA row changes cannot be reconstructed safely. To recover: stop DBLog,"
              + " verify the target matches the current source state or bootstrap the target, "
              + resetPersistedStateRecoveryStep("this mid-stream XA PREPARE")
              + ".");
    }
    if (!currentXaXid.equals(xid)) {
      throw new IllegalStateException(
          "MySQL XA PREPARE XID does not match active XA transaction: expected="
              + currentXaXid
              + " actual="
              + xid);
    }
    if (onePhase) {
      return commit(currentTransactionEventId(position), position, eventTimestamp);
    }
    preparedXaTransactions.put(xid, List.copyOf(currentEvents));
    reset();
    return Optional.empty();
  }

  private Optional<MySqlBinlogTransaction> commitXaTransaction(
      XaXid xid,
      boolean onePhase,
      MySqlSourcePosition position,
      Instant eventTimestamp) {
    if (onePhase) {
      if (currentXaXid == null) {
        reset();
        throw SourceRequiresFullDumpException.sourceLevel(
            "MySQL binlog session observed XA COMMIT ONE PHASE for XID ("
                + xid
                + ") without a preceding XA START on this stream; full dump required because"
                + " partial XA row changes cannot be reconstructed safely. To recover: stop DBLog,"
                + " verify the target matches the current source state or bootstrap the target, "
                + resetPersistedStateRecoveryStep("this mid-stream XA COMMIT ONE PHASE")
                + ".");
      }
      if (!currentXaXid.equals(xid)) {
        throw new IllegalStateException(
            "MySQL XA COMMIT ONE PHASE XID does not match active XA transaction: expected="
                + currentXaXid
                + " actual="
                + xid);
      }
      return commit(currentTransactionEventId(position), position, eventTimestamp);
    }
    if (currentXaXid != null) {
      if (!currentXaXid.equals(xid)) {
        throw new IllegalStateException(
            "MySQL XA COMMIT XID does not match active XA transaction: expected="
                + currentXaXid
                + " actual="
                + xid);
      }
      return commit(currentTransactionEventId(position), position, eventTimestamp);
    }
    if (!currentEvents.isEmpty()) {
      throw new IllegalStateException(
          "MySQL XA COMMIT arrived while an uncommitted non-XA transaction has buffered events");
    }
    List<ChangeEvent> preparedEvents = preparedXaTransactions.remove(xid);
    if (preparedEvents == null) {
      reset();
      throw SourceRequiresFullDumpException.sourceLevel(
          "MySQL binlog session observed XA COMMIT for an unprepared XID ("
              + xid
              + ") whose XA PREPARE was not observed on this stream; full dump required because"
              + " committed XA row changes cannot be reconstructed safely. To recover: stop DBLog,"
              + " verify the target matches the current source state or bootstrap the target, "
              + resetPersistedStateRecoveryStep("this unprepared XA COMMIT")
              + ".");
    }
    if (preparedEvents.isEmpty()) {
      reset();
      return Optional.empty();
    }
    String transactionId = currentTransactionEventId(position);
    List<ChangeEvent> committedEvents = new ArrayList<>(preparedEvents.size());
    for (ChangeEvent event : preparedEvents) {
      committedEvents.add(
          new ChangeEvent(
              event.tableId(),
              event.operationType(),
              event.captureOrigin(),
              event.primaryKey(),
              event.beforeRow(),
              event.afterRow(),
              position,
              transactionId,
              event.dumpId(),
              event.primaryKeyHash()));
    }
    MySqlBinlogTransaction transaction =
        new MySqlBinlogTransaction(
            transactionId, currentGtid, position, eventTimestamp, committedEvents);
    reset();
    return Optional.of(transaction);
  }

  private void rollbackXaTransaction(XaXid xid) {
    if (currentXaXid != null) {
      if (!currentXaXid.equals(xid)) {
        throw new IllegalStateException(
            "MySQL XA ROLLBACK XID does not match active XA transaction: expected="
                + currentXaXid
                + " actual="
                + xid);
      }
      rollback();
      return;
    }
    if (!currentEvents.isEmpty()) {
      throw new IllegalStateException(
          "MySQL XA ROLLBACK arrived while an uncommitted non-XA transaction has buffered events");
    }
    preparedXaTransactions.remove(xid);
    reset();
  }

  private static ParsedXaStatement parseXaStatement(String sql) {
    int pos = 2; // after "XA"
    pos = skipWhitespace(sql, pos);
    while (pos < sql.length() && Character.isLetter(sql.charAt(pos))) {
      pos++;
    }
    pos = skipWhitespace(sql, pos);
    ParsedHexBytes gtrid = parseXaByteLiteral(sql, pos);
    pos = skipWhitespace(sql, gtrid.nextIndex());
    String bqualHex = "";
    long formatId = 1L;
    if (pos < sql.length() && sql.charAt(pos) == ',') {
      pos = skipWhitespace(sql, pos + 1);
      ParsedHexBytes bqual = parseXaByteLiteral(sql, pos);
      bqualHex = bqual.hex();
      pos = skipWhitespace(sql, bqual.nextIndex());
      if (pos < sql.length() && sql.charAt(pos) == ',') {
        pos = skipWhitespace(sql, pos + 1);
        int numStart = pos;
        if (pos < sql.length() && (sql.charAt(pos) == '+' || sql.charAt(pos) == '-')) {
          pos++;
        }
        while (pos < sql.length() && Character.isDigit(sql.charAt(pos))) {
          pos++;
        }
        if (pos == numStart) {
          throw new IllegalStateException("Malformed MySQL XA formatID in SQL: " + sql);
        }
        try {
          formatId = Long.parseLong(sql.substring(numStart, pos));
        } catch (NumberFormatException ex) {
          throw new IllegalStateException("Malformed MySQL XA formatID in SQL: " + sql, ex);
        }
        if (formatId < 0L || formatId > 0xFFFF_FFFFL) {
          throw new IllegalStateException("Malformed MySQL XA formatID in SQL: " + sql);
        }
        pos = skipWhitespace(sql, pos);
      }
    }
    String trailing = sql.substring(pos).trim();
    while (trailing.endsWith(";")) {
      trailing = trailing.substring(0, trailing.length() - 1).trim();
    }
    boolean onePhase = trailing.toUpperCase(Locale.ROOT).matches("ONE\\s+PHASE");
    return new ParsedXaStatement(new XaXid(formatId, gtrid.hex(), bqualHex), onePhase);
  }

  private static int skipWhitespace(String sql, int pos) {
    while (pos < sql.length() && Character.isWhitespace(sql.charAt(pos))) {
      pos++;
    }
    return pos;
  }

  private static ParsedHexBytes parseXaByteLiteral(String sql, int pos) {
    if (pos >= sql.length()) {
      throw new IllegalStateException("Missing MySQL XA XID literal in SQL: " + sql);
    }
    char ch = sql.charAt(pos);
    if ((ch == 'X' || ch == 'x') && pos + 1 < sql.length() && sql.charAt(pos + 1) == '\'') {
      int start = pos + 2;
      int end = sql.indexOf('\'', start);
      if (end < 0) {
        throw new IllegalStateException("Unterminated hex XID literal in SQL: " + sql);
      }
      String hex = sql.substring(start, end).toLowerCase(Locale.ROOT);
      if ((hex.length() & 1) != 0) {
        throw new IllegalStateException("Odd-length hex XID literal in SQL: " + sql);
      }
      for (int i = 0; i < hex.length(); i++) {
        char c = hex.charAt(i);
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
          throw new IllegalStateException("Invalid hex character in XID literal: " + sql);
        }
      }
      return new ParsedHexBytes(hex, end + 1);
    }
    if (ch == '0' && pos + 1 < sql.length() && (sql.charAt(pos + 1) == 'x' || sql.charAt(pos + 1) == 'X')) {
      int start = pos + 2;
      int end = start;
      while (end < sql.length()) {
        char c = sql.charAt(end);
        if ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
          end++;
        } else {
          break;
        }
      }
      if (end == start) {
        throw new IllegalStateException("Empty or invalid 0x hex XID literal in SQL: " + sql);
      }
      if (end < sql.length()) {
        char delimiter = sql.charAt(end);
        if (!Character.isWhitespace(delimiter) && delimiter != ',' && delimiter != ';') {
          throw new IllegalStateException("Invalid hex character in 0x XID literal: " + sql);
        }
      }
      String hex = sql.substring(start, end).toLowerCase(Locale.ROOT);
      if ((hex.length() & 1) != 0) {
        hex = "0" + hex;
      }
      return new ParsedHexBytes(hex, end);
    }
    if (ch == '\'' || ch == '"') {
      char quote = ch;
      StringBuilder decoded = new StringBuilder();
      int idx = pos + 1;
      boolean closed = false;
      while (idx < sql.length()) {
        char current = sql.charAt(idx++);
        if (current == '\\' && idx < sql.length()) {
          decoded.append(decodeMySqlEscape(sql.charAt(idx++)));
        } else if (current == quote) {
          if (idx < sql.length() && sql.charAt(idx) == quote) {
            decoded.append(quote);
            idx++;
          } else {
            closed = true;
            break;
          }
        } else {
          decoded.append(current);
        }
      }
      if (!closed) {
        throw new IllegalStateException("Unterminated string XID literal in SQL: " + sql);
      }
      byte[] utf8 = decoded.toString().getBytes(StandardCharsets.UTF_8);
      return new ParsedHexBytes(HexFormat.of().formatHex(utf8), idx);
    }
    throw new IllegalStateException("Unsupported MySQL XA XID literal in SQL: " + sql);
  }

  private static char decodeMySqlEscape(char escaped) {
    return switch (escaped) {
      case '0' -> '\0';
      case 'b' -> '\b';
      case 'n' -> '\n';
      case 'r' -> '\r';
      case 't' -> '\t';
      case 'Z' -> '\u001A';
      case '\\' -> '\\';
      case '\'' -> '\'';
      case '"' -> '"';
      default -> escaped;
    };
  }

  private record ParsedHexBytes(String hex, int nextIndex) {}

  private record ParsedXaStatement(XaXid xid, boolean onePhase) {}

  private record XaXid(long formatId, String gtridHex, String bqualHex) {
    private static XaXid fromBytes(int formatId, byte[] gtrid, byte[] bqual) {
      HexFormat hexFormat = HexFormat.of();
      return new XaXid(
          Integer.toUnsignedLong(formatId),
          hexFormat.formatHex(gtrid),
          bqual == null ? "" : hexFormat.formatHex(bqual));
    }

    @Override
    public String toString() {
      return "X'" + gtridHex + "',X'" + bqualHex + "'," + formatId;
    }
  }

  private static Map<TableKey, TableSchema> indexSchemas(
      List<TableSchema> capturedSchemas, boolean caseInsensitiveTableNames) {
    Map<TableKey, TableSchema> indexed = new LinkedHashMap<>();
    for (TableSchema schema : capturedSchemas == null ? List.<TableSchema>of() : capturedSchemas) {
      TableKey key =
          tableKey(
              schema.tableId().schemaName(),
              schema.tableId().tableName(),
              caseInsensitiveTableNames);
      TableSchema previous = indexed.put(key, schema);
      if (previous != null) {
        throw new IllegalArgumentException(
            "MySQL captured schemas collide under server table-name casing: "
                + previous.tableId().displayName()
                + " vs "
                + schema.tableId().displayName());
      }
    }
    return Map.copyOf(indexed);
  }

  private static TableKey tableKey(
      String databaseName, String tableName, boolean caseInsensitiveTableNames) {
    if (caseInsensitiveTableNames) {
      return new TableKey(
          databaseName.toLowerCase(Locale.ROOT), tableName.toLowerCase(Locale.ROOT));
    }
    return new TableKey(databaseName, tableName);
  }

  private static String metadataDatabaseName(List<TableSchema> capturedSchemas, String fallback) {
    Objects.requireNonNull(fallback, "fallback");
    if (capturedSchemas != null && !capturedSchemas.isEmpty()) {
      return capturedSchemas.getFirst().tableId().databaseName();
    }
    return fallback;
  }

  private static String stringValue(Object value) {
    return value == null ? null : String.valueOf(value);
  }

  private static String requireNonBlank(String value, String name) {
    Objects.requireNonNull(value, name);
    if (value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private record TableContext(
      TableContextKind kind,
      TableId tableId,
      TableSchema schema,
      RowLayout rowLayout,
      RowLayout primaryKeyLayout,
      List<UserColumnPlan> userColumnPlans,
      int requiredTupleWidth,
      int tableColumnCount) {
  }

  private record UserColumnPlan(
      String columnName,
      int tupleIndex,
      int rowIndex,
      int primaryKeyIndex,
      UserValueDecoder decoder) {}

  private record DecodedUserRow(
      ImmutableRowImage primaryKey,
      ImmutableRowImage row,
      PrimaryKeyHash primaryKeyHash) {}

  @FunctionalInterface
  private interface UserValueDecoder {
    Object decode(Object value);
  }

  private enum TableContextKind {
    USER,
    WATERMARK,
    HEARTBEAT,
    IGNORED
  }

  private record TableKey(String databaseName, String tableName) {}

  private record TableMapColumnMetadata(
      MySqlBinlogMessage.TableMap tableMap,
      Map<Integer, String[]> enumLabelsByTupleIndex,
      Map<Integer, String[]> setLabelsByTupleIndex) {}

  private static TableMapColumnMetadata resolveTableMapColumnMetadata(
      TableSchema schema, MySqlBinlogMessage.TableMap tableMap, List<String> columnNames) {
    Map<Integer, String[]> enumLabelsByTupleIndex = new HashMap<>();
    Map<Integer, String[]> setLabelsByTupleIndex = new HashMap<>();
    List<String[]> enumValues = tableMap.enumValues();
    List<String[]> setValues = tableMap.setValues();
    byte[] columnTypes = tableMap.columnTypes();
    int[] columnMetadata = tableMap.columnMetadata();
    int enumCursor = 0;
    int setCursor = 0;
    if (columnTypes != null) {
      for (int index = 0; index < columnTypes.length; index++) {
        ColumnType wireType = effectiveWireColumnType(columnTypes, columnMetadata, index);
        if (wireType == ColumnType.ENUM) {
          if (enumCursor < enumValues.size()) {
            enumLabelsByTupleIndex.put(index, enumValues.get(enumCursor));
          }
          enumCursor++;
        } else if (wireType == ColumnType.SET) {
          if (setCursor < setValues.size()) {
            setLabelsByTupleIndex.put(index, setValues.get(setCursor));
          }
          setCursor++;
        }
      }
    } else if (!enumValues.isEmpty() || !setValues.isEmpty()) {
      Map<String, ColumnDefinition> columnsByName = new HashMap<>();
      for (ColumnDefinition column : schema.columns()) {
        columnsByName.put(column.name(), column);
      }
      for (int index = 0; index < columnNames.size(); index++) {
        ColumnDefinition column = columnsByName.get(columnNames.get(index));
        if (column == null) {
          continue;
        }
        if (isMysqlEnumSourceType(column.sourceType())) {
          if (enumCursor < enumValues.size()) {
            enumLabelsByTupleIndex.put(index, enumValues.get(enumCursor));
          }
          enumCursor++;
        } else if (isMysqlSetSourceType(column.sourceType())) {
          if (setCursor < setValues.size()) {
            setLabelsByTupleIndex.put(index, setValues.get(setCursor));
          }
          setCursor++;
        }
      }
    }
    return new TableMapColumnMetadata(tableMap, enumLabelsByTupleIndex, setLabelsByTupleIndex);
  }

  private static UserValueDecoder decoderFor(
      TableId tableId,
      ColumnDefinition definition,
      TableMapColumnMetadata columnMetadata,
      int tupleIndex) {
    if (definition == null) {
      return SKIP_DECODER;
    }
    if (!definition.supported()) {
      return definition.primaryKey() ? RAW_VALUE_DECODER : SKIP_DECODER;
    }
    MySqlBinlogMessage.TableMap tableMap = columnMetadata.tableMap();
    return switch (definition.neutralType()) {
      case BOOLEAN -> value -> value == null ? null : NeutralValueNormalizer.normalizeBooleanValue(value);
      case INTEGER -> integerDecoderFor(definition, tableMap, tupleIndex);
      case FLOAT, DECIMAL ->
          value -> value == null ? null : NeutralValueNormalizer.normalizeNumericValue(value);
      case STRING, XML ->
          value -> value == null ? null : NeutralValueNormalizer.normalizeStringLikeValue(value);
      case ENUM_STRING -> enumOrSetDecoderFor(tableId, definition, columnMetadata, tupleIndex);
      case JSON -> value ->
          value == null
              ? null
              : NeutralValueNormalizer.normalizeJsonValue(
                  MySqlValueDecoder.INSTANCE.decodeJson(value));
      case BINARY -> {
        int bitWidth = resolveBitWidth(tableMap, tupleIndex, definition);
        // The binlog drops trailing 0x00 bytes of BINARY(n); SELECT returns all n bytes. VARBINARY
        // and BLOB types do not start with "binary" and are left as delivered.
        int fixedBinaryLength =
            MySqlDialect.declaredTypeWidth(definition.sourceType(), "binary").orElse(0);
        yield value -> {
          if (value == null) {
            return null;
          }
          if (value instanceof BitSet bits) {
            return NeutralValueNormalizer.normalizeBitSetValue(bits, bitWidth);
          }
          byte[] bytes = NeutralValueNormalizer.normalizeBinaryValue(value);
          return bytes.length < fixedBinaryLength ? Arrays.copyOf(bytes, fixedBinaryLength) : bytes;
        };
      }
      case DATE -> value -> value == null ? null : normalizeBinlogDateValue(value);
      case TIME -> value -> value == null ? null : normalizeBinlogTimeValue(value);
      case TIMESTAMP ->
          isMysqlZoneAwareTimestamp(definition.sourceType())
              ? value -> value == null ? null : normalizeBinlogTimestampValue(value)
              : value -> value == null ? null : normalizeBinlogDatetimeValue(value);
      case UUID -> value -> value == null ? null : NeutralValueNormalizer.normalizeUuidValue(value);
      case UNSUPPORTED -> definition.primaryKey() ? RAW_VALUE_DECODER : SKIP_DECODER;
    };
  }

  private static UserValueDecoder integerDecoderFor(
      ColumnDefinition definition, MySqlBinlogMessage.TableMap tableMap, int tupleIndex) {
    if (isMysqlYearColumn(definition, tableMap, tupleIndex)) {
      // MySQL YEAR encodes 0000 as wire byte 0x00 and valid non-zero years 1901..2155 as 0x01..0xFF.
      // mysql-binlog-connector-java's AbstractRowsEventDataDeserializer.deserializeYear adds 1900
      // unconditionally (returning 1900 for 0x00), whereas JDBC getInt returns 0. Since 1900 is not
      // a valid MySQL YEAR value, mapping 1900 back to 0 aligns binlog decoding with SELECT chunks.
      return value -> {
        if (value == null) {
          return null;
        }
        Object normalized = NeutralValueNormalizer.normalizeIntegerValue(value);
        if (normalized instanceof Long longValue && longValue == 1900L) {
          return 0L;
        }
        return normalized;
      };
    }
    boolean unsigned =
        tableMap.signedness() != null
            ? tableMap.signedness().get(tupleIndex)
            : isUnsignedSourceType(definition.sourceType());
    int bitWidth = unsigned ? resolveIntegerBitWidth(tableMap, tupleIndex, definition) : 0;
    if (!unsigned || bitWidth <= 0) {
      return value -> value == null ? null : NeutralValueNormalizer.normalizeIntegerValue(value);
    }
    return value -> value == null ? null : normalizeUnsignedBinlogInteger(value, bitWidth);
  }

  private static boolean isMysqlYearColumn(
      ColumnDefinition definition, MySqlBinlogMessage.TableMap tableMap, int tupleIndex) {
    ColumnType wireType =
        effectiveWireColumnType(tableMap.columnTypes(), tableMap.columnMetadata(), tupleIndex);
    if (wireType == ColumnType.YEAR) {
      return true;
    }
    String sourceType = definition.sourceType();
    return sourceType != null && sourceType.trim().toLowerCase(Locale.ROOT).startsWith("year");
  }

  private static Object normalizeUnsignedBinlogInteger(Object value, int bitWidth) {
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long) {
      long raw = ((Number) value).longValue();
      if (raw >= 0L) {
        return raw;
      }
      return switch (bitWidth) {
        case 8 -> raw & 0xFFL;
        case 16 -> raw & 0xFFFFL;
        case 24 -> raw & 0xFF_FFFFL;
        case 32 -> Integer.toUnsignedLong((int) raw);
        case 64 -> BigInteger.valueOf(raw & Long.MAX_VALUE).setBit(63);
        default -> NeutralValueNormalizer.normalizeIntegerValue(value);
      };
    }
    return NeutralValueNormalizer.normalizeIntegerValue(value);
  }

  private static boolean isUnsignedSourceType(String sourceType) {
    if (sourceType == null) {
      return false;
    }
    String normalized = sourceType.toLowerCase(Locale.ROOT);
    return normalized.contains("unsigned") || normalized.contains("zerofill");
  }

  private static int resolveIntegerBitWidth(
      MySqlBinlogMessage.TableMap tableMap, int tupleIndex, ColumnDefinition definition) {
    ColumnType wireType =
        effectiveWireColumnType(tableMap.columnTypes(), tableMap.columnMetadata(), tupleIndex);
    if (wireType != null) {
      int fromWire =
          switch (wireType) {
            case TINY -> 8;
            case SHORT -> 16;
            case INT24 -> 24;
            case LONG -> 32;
            case LONGLONG -> 64;
            default -> 0;
          };
      if (fromWire > 0) {
        return fromWire;
      }
    }
    String normalized = definition.sourceType().trim().toLowerCase(Locale.ROOT);
    if (normalized.startsWith("tinyint")) {
      return 8;
    }
    if (normalized.startsWith("smallint")) {
      return 16;
    }
    if (normalized.startsWith("mediumint")) {
      return 24;
    }
    if (normalized.startsWith("int") || normalized.startsWith("integer")) {
      return 32;
    }
    if (normalized.startsWith("bigint")) {
      return 64;
    }
    return 0;
  }

  private static UserValueDecoder enumOrSetDecoderFor(
      TableId tableId,
      ColumnDefinition definition,
      TableMapColumnMetadata columnMetadata,
      int tupleIndex) {
    MySqlBinlogMessage.TableMap tableMap = columnMetadata.tableMap();
    ColumnType wireType =
        effectiveWireColumnType(tableMap.columnTypes(), tableMap.columnMetadata(), tupleIndex);
    boolean isSet = wireType == ColumnType.SET || isMysqlSetSourceType(definition.sourceType());
    boolean isEnum = !isSet && (wireType == ColumnType.ENUM || isMysqlEnumSourceType(definition.sourceType()));
    if (isSet) {
      String[] labels = columnMetadata.setLabelsByTupleIndex().get(tupleIndex);
      if (labels == null || labels.length == 0) {
        labels = parseEnumOrSetMembers(definition.sourceType());
      }
      String[] resolvedLabels = labels;
      return value -> value == null ? null : decodeSetValue(tableId, definition.name(), resolvedLabels, value);
    }
    if (isEnum) {
      String[] labels = columnMetadata.enumLabelsByTupleIndex().get(tupleIndex);
      if (labels == null || labels.length == 0) {
        labels = parseEnumOrSetMembers(definition.sourceType());
      }
      String[] resolvedLabels = labels;
      return value -> value == null ? null : decodeEnumValue(tableId, definition.name(), resolvedLabels, value);
    }
    return value -> value == null ? null : NeutralValueNormalizer.normalizeStringLikeValue(value);
  }

  private static String decodeEnumValue(
      TableId tableId, String columnName, String[] labels, Object value) {
    if (value instanceof Number number) {
      long ordinal;
      if (number instanceof BigInteger bigInteger) {
        if (bigInteger.compareTo(BigInteger.ZERO) == 0) {
          return "";
        }
        if (labels != null
            && bigInteger.signum() > 0
            && bigInteger.compareTo(BigInteger.valueOf(labels.length)) <= 0) {
          return labels[bigInteger.intValueExact() - 1];
        }
        throw SourceRequiresFullDumpException.forTable(
            tableId,
            "MySQL ENUM column "
                + tableId.displayName()
                + "."
                + columnName
                + " ordinal "
                + bigInteger
                + " cannot be resolved against known metadata (memberCount="
                + (labels == null ? 0 : labels.length)
                + "); full dump required.");
      }
      ordinal = number.longValue();
      if (ordinal == 0L) {
        return "";
      }
      if (labels != null && ordinal >= 1L && ordinal <= labels.length) {
        return labels[(int) (ordinal - 1L)];
      }
      throw SourceRequiresFullDumpException.forTable(
          tableId,
          "MySQL ENUM column "
              + tableId.displayName()
              + "."
              + columnName
              + " ordinal "
              + ordinal
              + " cannot be resolved against known metadata (memberCount="
              + (labels == null ? 0 : labels.length)
              + "); full dump required.");
    }
    return NeutralValueNormalizer.normalizeStringLikeValue(value);
  }

  private static String decodeSetValue(
      TableId tableId, String columnName, String[] labels, Object value) {
    if (value instanceof Number number) {
      long mask = number.longValue();
      if (mask == 0L) {
        return "";
      }
      if (labels == null) {
        throw SourceRequiresFullDumpException.forTable(
            tableId,
            "MySQL SET column "
                + tableId.displayName()
                + "."
                + columnName
                + " bitmask "
                + Long.toUnsignedString(mask)
                + " cannot be resolved because no SET member labels are available; full dump required.");
      }
      StringBuilder joined = new StringBuilder();
      for (int bit = 0; bit < 64; bit++) {
        if ((mask & (1L << bit)) != 0L) {
          if (bit >= labels.length) {
            throw SourceRequiresFullDumpException.forTable(
                tableId,
                "MySQL SET column "
                    + tableId.displayName()
                    + "."
                    + columnName
                    + " bit index "
                    + bit
                    + " exceeds known member count "
                    + labels.length
                    + "; full dump required.");
          }
          if (!joined.isEmpty()) {
            joined.append(',');
          }
          joined.append(labels[bit]);
        }
      }
      return joined.toString();
    }
    return NeutralValueNormalizer.normalizeStringLikeValue(value);
  }

  private static ColumnType effectiveWireColumnType(
      byte[] columnTypes, int[] columnMetadata, int columnIndex) {
    if (columnTypes == null || columnIndex < 0 || columnIndex >= columnTypes.length) {
      return null;
    }
    int typeCode = Byte.toUnsignedInt(columnTypes[columnIndex]);
    if (typeCode == ColumnType.STRING.getCode()
        && columnMetadata != null
        && columnIndex < columnMetadata.length) {
      int meta = columnMetadata[columnIndex];
      if (meta >= 256) {
        int meta0 = meta >>> 8;
        if ((meta0 & 0x30) != 0x30) {
          typeCode = meta0 | 0x30;
        } else if (meta0 == ColumnType.ENUM.getCode() || meta0 == ColumnType.SET.getCode()) {
          typeCode = meta0;
        }
      }
    }
    return ColumnType.byCode(typeCode);
  }

  private static boolean isMysqlEnumSourceType(String sourceType) {
    return matchesMysqlTypePrefix(sourceType, "enum");
  }

  private static boolean isMysqlSetSourceType(String sourceType) {
    return matchesMysqlTypePrefix(sourceType, "set");
  }

  private static boolean matchesMysqlTypePrefix(String sourceType, String keyword) {
    if (sourceType == null) {
      return false;
    }
    String normalized = sourceType.trim().toLowerCase(Locale.ROOT);
    if (!normalized.startsWith(keyword)) {
      return false;
    }
    int index = keyword.length();
    while (index < normalized.length() && Character.isWhitespace(normalized.charAt(index))) {
      index++;
    }
    return index == normalized.length() || normalized.charAt(index) == '(';
  }

  private static String[] parseEnumOrSetMembers(String sourceType) {
    if (sourceType == null) {
      return null;
    }
    int open = sourceType.indexOf('(');
    int close = sourceType.lastIndexOf(')');
    if (open < 0 || close <= open) {
      return null;
    }
    List<String> members = new ArrayList<>();
    int index = open + 1;
    boolean expectAnotherMember = false;
    while (index < close) {
      while (index < close && Character.isWhitespace(sourceType.charAt(index))) {
        index++;
      }
      if (index >= close) {
        break;
      }
      if (sourceType.charAt(index) != '\'') {
        return null;
      }
      expectAnotherMember = false;
      index++;
      StringBuilder label = new StringBuilder();
      boolean closed = false;
      while (index < close) {
        char ch = sourceType.charAt(index);
        if (ch == '\'') {
          if (index + 1 < close && sourceType.charAt(index + 1) == '\'') {
            label.append('\'');
            index += 2;
          } else {
            index++;
            closed = true;
            break;
          }
        } else if (ch == '\\' && index + 1 < close) {
          label.append(sourceType.charAt(index + 1));
          index += 2;
        } else {
          label.append(ch);
          index++;
        }
      }
      if (!closed) {
        return null;
      }
      members.add(label.toString());
      while (index < close && Character.isWhitespace(sourceType.charAt(index))) {
        index++;
      }
      if (index < close) {
        if (sourceType.charAt(index) != ',') {
          return null;
        }
        expectAnotherMember = true;
        index++;
      }
    }
    if (expectAnotherMember || members.isEmpty()) {
      return null;
    }
    return members.toArray(String[]::new);
  }

  private static int resolveBitWidth(
      MySqlBinlogMessage.TableMap tableMap, int tupleIndex, ColumnDefinition definition) {
    byte[] columnTypes = tableMap.columnTypes();
    int[] columnMetadata = tableMap.columnMetadata();
    if (columnTypes != null
        && columnMetadata != null
        && tupleIndex >= 0
        && tupleIndex < columnTypes.length
        && tupleIndex < columnMetadata.length
        && Byte.toUnsignedInt(columnTypes[tupleIndex]) == ColumnType.BIT.getCode()) {
      int meta = columnMetadata[tupleIndex];
      int wireBitWidth = ((meta >>> 8) * 8) + (meta & 0xFF);
      if (wireBitWidth > 0) {
        return wireBitWidth;
      }
    }
    return MySqlDialect.bitWidth(definition.sourceType()).orElse(0);
  }

  /**
   * DATE half of the epoch-convention split documented on {@link #normalizeBinlogTimeValue}.
   *
   * <p>{@code AbstractRowsEventDataDeserializer#deserializeDate} builds its {@code java.sql.Date}
   * from the same GMT-based epoch. Reading it back with {@code Date#toLocalDate()} resolves the
   * calendar day in the JVM default zone, so in any zone with a negative UTC offset every
   * LOG-origin date lands a day early while the chunk path reports the correct one. DATE is a
   * supported primary-key type, so the two origins would also key differently.
   */
  private static Object normalizeBinlogDateValue(Object value) {
    if (value instanceof Long epochMicros) {
      long epochMilli = Math.floorDiv(epochMicros, 1_000L);
      if (epochMilli >= GREGORIAN_CUTOVER_EPOCH_MILLI) {
        return epochMicrosToInstant(epochMicros).atOffset(ZoneOffset.UTC).toLocalDate();
      }
      Calendar calendar = Calendar.getInstance(GMT_TIMEZONE);
      calendar.setTimeInMillis(epochMilli);
      return LocalDate.of(
          calendar.get(Calendar.YEAR),
          calendar.get(Calendar.MONTH) + 1,
          calendar.get(Calendar.DAY_OF_MONTH));
    }
    if (value instanceof java.sql.Date date) {
      long epochMilli = date.getTime();
      if (epochMilli >= GREGORIAN_CUTOVER_EPOCH_MILLI) {
        return Instant.ofEpochMilli(epochMilli).atOffset(ZoneOffset.UTC).toLocalDate();
      }
      // Before the cutover the connector builds the epoch with a GMT GregorianCalendar, which is
      // Julian there, so a proleptic-Gregorian reading drifts (ten days by the 16th century) in
      // every zone including UTC. MySQL DATE reaches back to 1000-01-01, so this is reachable.
      // Calendar is not thread-safe and is mutated here, so allocate fresh as the chunk reader does.
      Calendar calendar = Calendar.getInstance(GMT_TIMEZONE);
      calendar.setTimeInMillis(epochMilli);
      return LocalDate.of(
          calendar.get(Calendar.YEAR),
          calendar.get(Calendar.MONTH) + 1,
          calendar.get(Calendar.DAY_OF_MONTH));
    }
    return NeutralValueNormalizer.normalizeDateValue(value);
  }

  private static Object normalizeBinlogTimeValue(Object value) {
    if (value instanceof Long epochMicros) {
      return epochMicrosToInstant(epochMicros).atOffset(ZoneOffset.UTC).toLocalTime();
    }
    if (value instanceof java.sql.Time time) {
      return Instant.ofEpochMilli(time.getTime()).atOffset(ZoneOffset.UTC).toLocalTime();
    }
    return NeutralValueNormalizer.normalizeTimeValue(value);
  }

  private static Object normalizeBinlogTimestampValue(Object value) {
    if (value instanceof Long epochMicros) {
      return epochMicrosToInstant(epochMicros);
    }
    return NeutralValueNormalizer.normalizeTimestampValue(value);
  }

  private static boolean isMysqlZoneAwareTimestamp(String sourceType) {
    return sourceType != null && sourceType.trim().toLowerCase(Locale.ROOT).startsWith("timestamp");
  }

  /**
   * Decodes MySQL {@code DATETIME} binlog values as zone-less {@link LocalDateTime} to match the
   * JDBC chunk reader. With {@code DATE_AND_TIME_AS_LONG_MICRO} enabled, the connector delivers
   * GMT-based epoch microseconds (with Julian-Gregorian cutover below 1582-10-15). Also retains
   * support for {@link java.util.Date} and {@link java.sql.Timestamp} inputs.
   */
  private static Object normalizeBinlogDatetimeValue(Object value) {
    if (value instanceof LocalDateTime localDateTime) {
      return localDateTime;
    }
    if (value instanceof Long epochMicros) {
      long epochMilli = Math.floorDiv(epochMicros, 1_000L);
      if (epochMilli >= GREGORIAN_CUTOVER_EPOCH_MILLI) {
        return epochMicrosToInstant(epochMicros).atOffset(ZoneOffset.UTC).toLocalDateTime();
      }
      int subMilliMicros = (int) Math.floorMod(epochMicros, 1_000L);
      Calendar calendar = Calendar.getInstance(GMT_TIMEZONE);
      calendar.setTimeInMillis(epochMilli);
      int nanos = calendar.get(Calendar.MILLISECOND) * 1_000_000 + subMilliMicros * 1_000;
      return LocalDateTime.of(
          calendar.get(Calendar.YEAR),
          calendar.get(Calendar.MONTH) + 1,
          calendar.get(Calendar.DAY_OF_MONTH),
          calendar.get(Calendar.HOUR_OF_DAY),
          calendar.get(Calendar.MINUTE),
          calendar.get(Calendar.SECOND),
          nanos);
    }
    if (value instanceof java.util.Date date) {
      long epochMilli = date.getTime();
      if (epochMilli >= GREGORIAN_CUTOVER_EPOCH_MILLI) {
        if (value instanceof java.sql.Timestamp timestamp) {
          return timestamp.toInstant().atOffset(ZoneOffset.UTC).toLocalDateTime();
        }
        return Instant.ofEpochMilli(epochMilli).atOffset(ZoneOffset.UTC).toLocalDateTime();
      }
      Calendar calendar = Calendar.getInstance(GMT_TIMEZONE);
      calendar.setTimeInMillis(epochMilli);
      int nanos =
          value instanceof java.sql.Timestamp timestamp
              ? timestamp.getNanos()
              : calendar.get(Calendar.MILLISECOND) * 1_000_000;
      return LocalDateTime.of(
          calendar.get(Calendar.YEAR),
          calendar.get(Calendar.MONTH) + 1,
          calendar.get(Calendar.DAY_OF_MONTH),
          calendar.get(Calendar.HOUR_OF_DAY),
          calendar.get(Calendar.MINUTE),
          calendar.get(Calendar.SECOND),
          nanos);
    }
    return NeutralValueNormalizer.normalizeLocalDateTimeValue(value);
  }

  private static Instant epochMicrosToInstant(long epochMicros) {
    long epochSecond = Math.floorDiv(epochMicros, 1_000_000L);
    long nanoAdjustment = Math.floorMod(epochMicros, 1_000_000L) * 1_000L;
    return Instant.ofEpochSecond(epochSecond, nanoAdjustment);
  }
}
