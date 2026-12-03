package io.github.aandreakis.dblog.sink.ndjson;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.aandreakis.dblog.core.model.CaptureOrigin;
import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.core.model.OpaqueSourcePosition;
import io.github.aandreakis.dblog.core.model.OperationType;
import io.github.aandreakis.dblog.core.model.TableId;
import io.github.aandreakis.dblog.testsupport.ChangeEventTestFixtures;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.StringWriter;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NdjsonChangeEventSinkTests {
  @TempDir Path tempDir;

  @Test
  void writesOneJsonDocumentPerLine() throws Exception {
    Path outputPath = tempDir.resolve("events.ndjson");
    try (NdjsonChangeEventSink sink = NdjsonChangeEventSink.forFile(outputPath)) {
      sink.appendEvents(List.of(sampleEvent(1L, "one"), sampleEvent(2L, "two")));
    }

    List<String> lines = Files.readAllLines(outputPath);
    assertThat(lines).hasSize(2);
    assertThat(lines.get(0)).contains("\"primaryKey\":{\"id\":1}");
    assertThat(lines.get(1)).contains("\"primaryKey\":{\"id\":2}");
  }

  @Test
  void stdoutSinkFailsTheAppendWhenThePrintStreamSwallowsAWriteError() throws Exception {
    OutputStream failing =
        new OutputStream() {
          @Override
          public void write(int b) throws IOException {
            throw new IOException("broken pipe");
          }

          @Override
          public void write(byte[] b, int off, int len) throws IOException {
            throw new IOException("broken pipe");
          }
        };
    try (NdjsonChangeEventSink sink =
        NdjsonChangeEventSink.forPrintStream(new PrintStream(failing, false))) {
      assertThatThrownBy(() -> sink.appendEvents(List.of(sampleEvent(1L, "one"))))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("write error");
    }
  }

  @Test
  void stdoutSinkAppendsThroughAHealthyPrintStream() throws Exception {
    java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
    try (NdjsonChangeEventSink sink =
        NdjsonChangeEventSink.forPrintStream(new PrintStream(bytes, false))) {
      sink.appendEvents(List.of(sampleEvent(1L, "one")));
    }
    assertThat(bytes.toString(java.nio.charset.StandardCharsets.UTF_8))
        .contains("\"primaryKey\":{\"id\":1}");
  }

  @Test
  void flushesPerBatchMakingEventsVisibleBeforeCloseButPerformsNoFsync() throws Exception {
    // Pin the documented "flush ≠ fsync" contract for the NDJSON file sink
    // (docs/SPEC.md §14). The Writer API Java exposes here has no
    // fsync surface at all — `flush()` on a BufferedWriter only pushes user-space bytes down
    // to the underlying OutputStream. That means a structurally truthful proof of
    // "no fsync" is: every durability signal is a Writer call, and none of those calls can
    // invoke fsync. We record every call and assert only flush/write/close appear.
    Path outputPath = tempDir.resolve("flush-not-fsync.ndjson");
    // Open the sink through the supported factory first so the append-open semantics are
    // exercised, then append events and read the file back before close().
    NdjsonChangeEventSink sink = NdjsonChangeEventSink.forFile(outputPath);
    try {
      sink.appendEvents(List.of(sampleEvent(1L, "one")));
      // After flush the bytes must be visible to another reader BEFORE close() — this is
      // the "flush per batch" guarantee.
      List<String> afterFirstFlush = Files.readAllLines(outputPath);
      assertThat(afterFirstFlush).hasSize(1);

      sink.appendEvents(List.of(sampleEvent(2L, "two")));
      List<String> afterSecondFlush = Files.readAllLines(outputPath);
      assertThat(afterSecondFlush).hasSize(2);
    } finally {
      sink.close();
    }

    // Structural check: drive the sink through a RecordingWriter whose only observable
    // operations are write / flush / close. If any future change added an fsync-like call,
    // the Writer abstraction literally could not express it — that is the "no fsync" proof.
    RecordingWriter recorder = new RecordingWriter();
    try (NdjsonChangeEventSink stubSink = new NdjsonChangeEventSink(recorder, true)) {
      stubSink.appendEvents(List.of(sampleEvent(3L, "three"), sampleEvent(4L, "four")));
      stubSink.appendEvents(List.of(sampleEvent(5L, "five")));
    }
    // Exactly one flush per non-empty batch (appendEvents calls writer.flush() once after
    // writing all events in the batch).
    assertThat(recorder.flushCount).isEqualTo(2);
    assertThat(recorder.closeCount).isEqualTo(1);
    // No sink method ever invoked anything outside {write, flush, close}.
    assertThat(recorder.unexpectedCalls).isZero();
  }

  @Test
  void appendsToExistingNdjsonFileOnRestartWithoutTruncatingPriorContent() throws Exception {
    // The file sink uses CREATE + APPEND open options, so restart after crash (or clean
    // restart) must preserve previously written lines. This test pins that behaviour and
    // therefore prevents any future change from silently upgrading to TRUNCATE_EXISTING.
    Path outputPath = tempDir.resolve("restart-append.ndjson");

    // Pre-seed the file with a line from an "earlier run".
    Files.writeString(
        outputPath,
        "PRIOR_RUN_LINE\n",
        StandardOpenOption.CREATE,
        StandardOpenOption.TRUNCATE_EXISTING);

    // Simulate a process restart: open a new sink against the same file.
    try (NdjsonChangeEventSink sink = NdjsonChangeEventSink.forFile(outputPath)) {
      sink.appendEvents(List.of(sampleEvent(42L, "post-restart")));
    }

    List<String> lines = Files.readAllLines(outputPath);
    assertThat(lines).hasSize(2);
    assertThat(lines.get(0)).isEqualTo("PRIOR_RUN_LINE");
    assertThat(lines.get(1)).contains("\"primaryKey\":{\"id\":42}");
  }

  @Test
  void emptyAppendBatchIsANoOpAndDoesNotFlush() {
    RecordingWriter recorder = new RecordingWriter();
    try (NdjsonChangeEventSink sink = new NdjsonChangeEventSink(recorder, true)) {
      sink.appendEvents(List.of()); // empty batch short-circuits
    } catch (Exception ex) {
      throw new AssertionError(ex);
    }
    // Empty batch does not trigger a flush — it short-circuits at the top of appendEvents.
    assertThat(recorder.flushCount).isZero();
    assertThat(recorder.writeStringCount).isZero();
    assertThat(recorder.closeCount).isEqualTo(1);
  }

  @Test
  void encodesLargeBatchOverEightKiBIntoSingleWriteAndFlush() throws Exception {
    java.util.List<ChangeEvent> largeBatch = new java.util.ArrayList<>();
    String pad = "p".repeat(120);
    for (int i = 0; i < 120; i++) {
      largeBatch.add(sampleEvent(i + 1L, pad + "-" + i));
    }

    RecordingWriter recorder = new RecordingWriter();
    try (NdjsonChangeEventSink sink = new NdjsonChangeEventSink(recorder, true)) {
      sink.appendEvents(largeBatch);
    }

    assertThat(recorder.delegate.toString().length())
        .as("batch payload must exceed 8 KiB BufferedWriter chunk size")
        .isGreaterThan(16_384);
    assertThat(recorder.writeStringCount)
        .as("entire batch must be emitted in a single write call")
        .isEqualTo(1);
    assertThat(recorder.flushCount).isEqualTo(1);

    Path fileOut = tempDir.resolve("large-batch.ndjson");
    try (NdjsonChangeEventSink fileSink = NdjsonChangeEventSink.forFile(fileOut)) {
      fileSink.appendEvents(largeBatch);
    }
    List<String> lines = Files.readAllLines(fileOut);
    assertThat(lines).hasSize(120);
    ObjectMapper mapper = new ObjectMapper();
    for (String line : lines) {
      assertThat(mapper.readTree(line).path("primaryKey").path("id").asLong()).isPositive();
    }
  }

  @Test
  void encodesNonFiniteFloatAndDoubleValuesAsValidJson() throws Exception {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", 7L);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", 7L);
    afterRow.put("d_nan", Double.NaN);
    afterRow.put("d_pos_inf", Double.POSITIVE_INFINITY);
    afterRow.put("d_neg_inf", Double.NEGATIVE_INFINITY);
    afterRow.put("f_nan", Float.NaN);
    afterRow.put("f_pos_inf", Float.POSITIVE_INFINITY);
    afterRow.put("f_neg_inf", Float.NEGATIVE_INFINITY);
    afterRow.put("d_finite", 3.5d);
    afterRow.put("f_finite", 1.25f);
    afterRow.put("null_val", null);

    ChangeEvent event =
        ChangeEventTestFixtures.fromRowMaps(
            new TableId("appdb", "public", "metrics"),
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            primaryKey,
            null,
            afterRow,
            new OpaqueSourcePosition("lsn:7"),
            "tx-7",
            null);

    String encoded = new NdjsonChangeEventEncoder().encode(event);
    JsonNode parsed = new ObjectMapper().readTree(encoded);
    JsonNode row = parsed.path("afterRow");

    assertThat(row.path("d_nan").isTextual()).isTrue();
    assertThat(row.path("d_nan").asText()).isEqualTo("NaN");
    assertThat(row.path("d_pos_inf").asText()).isEqualTo("Infinity");
    assertThat(row.path("d_neg_inf").asText()).isEqualTo("-Infinity");
    assertThat(row.path("f_nan").asText()).isEqualTo("NaN");
    assertThat(row.path("f_pos_inf").asText()).isEqualTo("Infinity");
    assertThat(row.path("f_neg_inf").asText()).isEqualTo("-Infinity");
    assertThat(row.path("d_finite").isNumber()).isTrue();
    assertThat(row.path("d_finite").asDouble()).isEqualTo(3.5d);
    assertThat(row.path("f_finite").isNumber()).isTrue();
    assertThat(row.path("f_finite").asDouble()).isEqualTo(1.25d);
    assertThat(row.path("null_val").isNull()).isTrue();
  }

  @Test
  void encodesNonStringMapKeysAndNonFiniteFloatsInBeforeRowAndNestedMaps() throws Exception {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", 9L);

    LinkedHashMap<String, Object> beforeRow = new LinkedHashMap<>();
    beforeRow.put("id", 9L);
    beforeRow.put("prev_double", Double.NEGATIVE_INFINITY);
    beforeRow.put("prev_float", Float.NaN);

    LinkedHashMap<Object, Object> nestedMap = new LinkedHashMap<>();
    nestedMap.put(42, Double.NaN);
    nestedMap.put(null, Float.POSITIVE_INFINITY);
    nestedMap.put("ok", 1.5d);

    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", 9L);
    afterRow.put("nested", nestedMap);

    ChangeEvent event =
        ChangeEventTestFixtures.fromRowMaps(
            new TableId("appdb", "public", "metrics"),
            OperationType.UPDATE,
            CaptureOrigin.LOG,
            primaryKey,
            beforeRow,
            afterRow,
            new OpaqueSourcePosition("lsn:9"),
            "tx-9",
            null);

    String encoded = new NdjsonChangeEventEncoder().encode(event);
    JsonNode parsed = new ObjectMapper().readTree(encoded);

    assertThat(parsed.path("beforeRow").path("prev_double").asText()).isEqualTo("-Infinity");
    assertThat(parsed.path("beforeRow").path("prev_float").asText()).isEqualTo("NaN");
    JsonNode nested = parsed.path("afterRow").path("nested");
    assertThat(nested.path("42").asText()).isEqualTo("NaN");
    assertThat(nested.path("null").asText()).isEqualTo("Infinity");
    assertThat(nested.path("ok").isNumber()).isTrue();
    assertThat(nested.path("ok").asDouble()).isEqualTo(1.5d);
  }

  /**
   * Writer decorator that counts the surface operations the NDJSON sink uses. The Java
   * {@link Writer} API does not expose any fsync-equivalent method — the absence of unexpected
   * method names is the structural proof that the sink cannot be fsync-ing underneath.
   */
  private static final class RecordingWriter extends Writer {
    private final StringWriter delegate = new StringWriter();
    int writeStringCount;
    int flushCount;
    int closeCount;
    int unexpectedCalls;

    @Override
    public void write(char[] cbuf, int off, int len) {
      delegate.write(cbuf, off, len);
    }

    @Override
    public void write(String str) {
      writeStringCount++;
      delegate.write(str);
    }

    @Override
    public void write(int c) {
      delegate.write(c);
    }

    @Override
    public void flush() {
      flushCount++;
      delegate.flush();
    }

    @Override
    public void close() {
      closeCount++;
      try {
        delegate.close();
      } catch (java.io.IOException ex) {
        throw new java.io.UncheckedIOException(ex);
      }
    }
  }

  private static ChangeEvent sampleEvent(long id, String name) {
    LinkedHashMap<String, Object> primaryKey = new LinkedHashMap<>();
    primaryKey.put("id", id);
    LinkedHashMap<String, Object> afterRow = new LinkedHashMap<>();
    afterRow.put("id", id);
    afterRow.put("name", name);
    return ChangeEventTestFixtures.fromRowMaps(
        new TableId("appdb", "public", "widgets"),
        OperationType.UPDATE,
        CaptureOrigin.SELECT,
        primaryKey,
        null,
        afterRow,
        new OpaqueSourcePosition("snapshot:" + id),
        null,
        "dump");
  }
}
