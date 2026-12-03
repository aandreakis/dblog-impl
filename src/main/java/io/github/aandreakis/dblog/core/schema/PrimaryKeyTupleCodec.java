package io.github.aandreakis.dblog.core.schema;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

/** Encodes primary-key tuples for persistence and transport at DBLog's storage edges. */
public final class PrimaryKeyTupleCodec {
  private static final String PREFIX_V1 = "pkt:v1:";
  private static final String PREFIX_V2 = "pkt:v2:";
  // V1 writes 3 DataOutputStream UTF strings (2-byte length prefix each).
  private static final int MIN_V1_ENCODED_ENTRY_BYTES = 6;
  // V2 writes 3 UTF-8 strings with 4-byte length prefixes each.
  private static final int MIN_V2_ENCODED_ENTRY_BYTES = 12;

  private PrimaryKeyTupleCodec() {}

  public static String encode(PrimaryKeyTuple tuple) {
    Objects.requireNonNull(tuple, "tuple");
    try {
      ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      DataOutputStream output = new DataOutputStream(buffer);
      output.writeInt(tuple.columnNames().size());
      for (int index = 0; index < tuple.columnNames().size(); index++) {
        writeUtf8(output, tuple.columnNames().get(index));
        writeUtf8(output, tuple.values().get(index).neutralType().name());
        writeUtf8(output, tuple.values().get(index).literal());
      }
      output.flush();
      return PREFIX_V2 + Base64.getUrlEncoder().withoutPadding().encodeToString(buffer.toByteArray());
    } catch (IOException e) {
      throw new IllegalStateException("failed to encode primary-key tuple", e);
    }
  }

  public static PrimaryKeyTuple decode(String encoded) {
    Objects.requireNonNull(encoded, "encoded");
    boolean v2;
    String payload;
    int minEntryBytes;
    if (encoded.startsWith(PREFIX_V2)) {
      v2 = true;
      payload = encoded.substring(PREFIX_V2.length());
      minEntryBytes = MIN_V2_ENCODED_ENTRY_BYTES;
    } else if (encoded.startsWith(PREFIX_V1)) {
      v2 = false;
      payload = encoded.substring(PREFIX_V1.length());
      minEntryBytes = MIN_V1_ENCODED_ENTRY_BYTES;
    } else {
      throw new IllegalArgumentException(
          "unsupported primary-key tuple encoding, expected "
              + PREFIX_V2
              + " or "
              + PREFIX_V1
              + " prefix");
    }
    try {
      byte[] bytes = Base64.getUrlDecoder().decode(payload);
      if (bytes.length < Integer.BYTES) {
        throw new IllegalArgumentException("encoded primary-key tuple payload is truncated");
      }
      DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes));
      int count = input.readInt();
      if (count <= 0) {
        throw new IllegalArgumentException("encoded primary-key tuple must contain at least one column");
      }
      int remainingBytes = bytes.length - Integer.BYTES;
      if ((long) count * minEntryBytes > remainingBytes) {
        throw new IllegalArgumentException(
            "encoded primary-key tuple column count "
                + count
                + " exceeds remaining payload length ("
                + remainingBytes
                + " bytes)");
      }
      List<String> columnNames = new ArrayList<>(count);
      List<PrimaryKeyValue> values = new ArrayList<>(count);
      for (int index = 0; index < count; index++) {
        String columnName = v2 ? readUtf8(input) : input.readUTF();
        String neutralTypeName = v2 ? readUtf8(input) : input.readUTF();
        String literal = v2 ? readUtf8(input) : input.readUTF();
        columnNames.add(columnName);
        NeutralColumnType neutralType = NeutralColumnType.valueOf(neutralTypeName);
        values.add(PrimaryKeyValue.fromLiteral(neutralType, literal));
      }
      if (input.available() != 0) {
        throw new IllegalArgumentException(
            "encoded primary-key tuple contains " + input.available() + " trailing bytes");
      }
      return PrimaryKeyTuple.fromValues(columnNames, values);
    } catch (IOException | DateTimeException e) {
      throw new IllegalArgumentException("failed to decode primary-key tuple", e);
    }
  }

  private static void writeUtf8(DataOutputStream output, String value) throws IOException {
    byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
    output.writeInt(utf8.length);
    output.write(utf8);
  }

  private static String readUtf8(DataInputStream input) throws IOException {
    int length = input.readInt();
    if (length < 0) {
      throw new IllegalArgumentException(
          "encoded primary-key tuple field length must be non-negative: " + length);
    }
    int remaining = input.available();
    if (length > remaining) {
      throw new IllegalArgumentException(
          "encoded primary-key tuple field length "
              + length
              + " exceeds remaining payload length ("
              + remaining
              + " bytes)");
    }
    byte[] utf8 = new byte[length];
    input.readFully(utf8);
    try {
      return StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(utf8))
          .toString();
    } catch (CharacterCodingException e) {
      throw new IllegalArgumentException("encoded primary-key tuple contains malformed UTF-8", e);
    }
  }

  public static String encodeNullable(PrimaryKeyTuple tuple) {
    return tuple == null ? null : encode(tuple);
  }

  public static PrimaryKeyTuple decodeNullable(String encoded) {
    return encoded == null ? null : decode(encoded);
  }
}
