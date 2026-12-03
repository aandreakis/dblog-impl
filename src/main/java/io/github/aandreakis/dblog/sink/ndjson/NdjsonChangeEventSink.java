package io.github.aandreakis.dblog.sink.ndjson;

import io.github.aandreakis.dblog.core.model.ChangeEvent;
import io.github.aandreakis.dblog.sink.api.ChangeEventSink;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Objects;

public final class NdjsonChangeEventSink implements ChangeEventSink {
  private final OutputStream outputStream;
  private final Writer writer;
  private final boolean closeOutput;
  private final NdjsonChangeEventEncoder encoder;

  public NdjsonChangeEventSink(Writer writer, boolean closeWriter) {
    this.outputStream = null;
    this.writer = Objects.requireNonNull(writer, "writer");
    this.closeOutput = closeWriter;
    this.encoder = new NdjsonChangeEventEncoder();
  }

  private NdjsonChangeEventSink(OutputStream outputStream, boolean closeOutput) {
    this.outputStream = Objects.requireNonNull(outputStream, "outputStream");
    this.writer = null;
    this.closeOutput = closeOutput;
    this.encoder = new NdjsonChangeEventEncoder();
  }

  public static NdjsonChangeEventSink forFile(Path path) {
    Objects.requireNonNull(path, "path");
    try {
      Path absolutePath = path.toAbsolutePath().normalize();
      Path parent = absolutePath.getParent();
      if (parent != null) {
        Files.createDirectories(parent);
      }
      // Append-only semantics so process restarts do not clobber prior output. This sink is
      // non-durable (it flushes per batch without fsync), so duplicates on replay and event
      // loss on power failure are expected tradeoffs. Operators needing durable output should
      // configure the JDBC apply sink instead.
      OutputStream outputStream =
          Files.newOutputStream(
              absolutePath,
              StandardOpenOption.CREATE,
              StandardOpenOption.APPEND,
              StandardOpenOption.WRITE);
      return new NdjsonChangeEventSink(outputStream, true);
    } catch (IOException ex) {
      throw new IllegalStateException("Failed to open NDJSON sink file: " + path, ex);
    }
  }

  public static NdjsonChangeEventSink stdout() {
    return forPrintStream(System.out);
  }

  /** Test seam for {@link #stdout()}: wraps a non-owned {@link PrintStream}. */
  static NdjsonChangeEventSink forPrintStream(PrintStream printStream) {
    return new NdjsonChangeEventSink(printStream, false);
  }

  @Override
  public void appendEvents(List<ChangeEvent> events) {
    Objects.requireNonNull(events, "events");
    if (events.isEmpty()) {
      return;
    }
    StringBuilder batch = new StringBuilder(Math.max(256, events.size() * 128));
    for (ChangeEvent event : events) {
      batch.append(encoder.encode(event)).append('\n');
    }
    try {
      if (outputStream != null) {
        // Encode the whole batch into a single byte buffer so a single write + flush avoids
        // mid-line 8 KiB BufferedWriter overflows.
        byte[] encodedBatch = batch.toString().getBytes(StandardCharsets.UTF_8);
        outputStream.write(encodedBatch);
        outputStream.flush();
        // PrintStream (System.out) swallows IOException and only records it. Fail the append so
        // a batch that was never written is not acknowledged.
        if (outputStream instanceof PrintStream printStream && printStream.checkError()) {
          throw new IllegalStateException(
              "Failed to append NDJSON sink events: the output stream reported a write error");
        }
      } else {
        writer.write(batch.toString());
        writer.flush();
      }
    } catch (IOException ex) {
      throw new IllegalStateException("Failed to append NDJSON sink events", ex);
    }
  }

  @Override
  public void close() throws Exception {
    if (outputStream != null) {
      if (closeOutput) {
        outputStream.close();
      } else {
        outputStream.flush();
      }
    } else if (closeOutput) {
      writer.close();
    } else {
      writer.flush();
    }
  }
}
