package io.github.aandreakis.dblog.core.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;

class PrimaryKeyTupleCodecTests {
  @Test
  void roundTripsSingleCompositeAndNullablePrimaryKeyTuples() {
    ColumnDefinition tenant =
        new ColumnDefinition("tenant_id", "varchar(64)", NeutralColumnType.STRING, true, 1, false);
    ColumnDefinition orderId =
        new ColumnDefinition("order_id", "bigint", NeutralColumnType.INTEGER, true, 2, false);

    PrimaryKeyTuple single = PrimaryKeyTuple.fromLiteral(List.of(orderId), "42");
    PrimaryKeyTuple composite =
        PrimaryKeyTuple.fromLiteral(List.of(tenant, orderId), "(acme,99)");

    assertThat(PrimaryKeyTupleCodec.decode(PrimaryKeyTupleCodec.encode(single))).isEqualTo(single);
    assertThat(PrimaryKeyTupleCodec.decode(PrimaryKeyTupleCodec.encode(composite)))
        .isEqualTo(composite);
    assertThat(PrimaryKeyTupleCodec.encodeNullable(null)).isNull();
    assertThat(PrimaryKeyTupleCodec.decodeNullable(null)).isNull();
    assertThat(PrimaryKeyTupleCodec.decodeNullable(PrimaryKeyTupleCodec.encodeNullable(single)))
        .isEqualTo(single);
  }

  @Test
  void rejectsInflatedColumnCountBeforeAllocatingArrays() throws Exception {
    String maxIntCount = encodeRawCount(Integer.MAX_VALUE);
    String hundredMillionCount = encodeRawCount(100_000_000);
    String oversizedSmallCount = encodeRawCountWithPadding(5, 10);

    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(maxIntCount))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeds");
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(hundredMillionCount))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeds");
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(oversizedSmallCount))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeds");
  }

  @Test
  void rejectsNonPositiveTruncatedAndMalformedEncodedBlobsWithIllegalArgumentException()
      throws Exception {
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(encodeRawCount(0)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(encodeRawCount(-1)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(encodeRawCount(Integer.MIN_VALUE)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode("pkt:v1:"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                PrimaryKeyTupleCodec.decode(
                    "pkt:v1:" + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {1, 2})))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode("wrong-prefix"))
        .isInstanceOf(IllegalArgumentException.class);

    // Corrupt temporal literal inside an otherwise structurally valid encoded tuple.
    ByteArrayOutputStream buf = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(buf)) {
      out.writeInt(1);
      out.writeUTF("created_day");
      out.writeUTF("DATE");
      out.writeUTF("not-a-valid-date");
    }
    String corruptDateBlob =
        "pkt:v1:" + Base64.getUrlEncoder().withoutPadding().encodeToString(buf.toByteArray());
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(corruptDateBlob))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void roundTripsLargeStringAndBinaryPrimaryKeysOver65535BytesUsingV2Format() {
    ColumnDefinition stringPk =
        new ColumnDefinition("payload", "text", NeutralColumnType.STRING, true, false);
    ColumnDefinition binaryPk =
        new ColumnDefinition("raw_key", "bytea", NeutralColumnType.BINARY, true, false);

    PrimaryKeyTuple largeString =
        PrimaryKeyTuple.fromLiteral(List.of(stringPk), "x".repeat(70_000));
    byte[] rawBytes = new byte[35_000];
    for (int i = 0; i < rawBytes.length; i++) {
      rawBytes[i] = (byte) (i & 0xFF);
    }
    PrimaryKeyTuple largeBinary =
        PrimaryKeyTuple.fromRow(List.of(binaryPk), java.util.Map.of("raw_key", rawBytes));

    String encodedString = PrimaryKeyTupleCodec.encode(largeString);
    String encodedBinary = PrimaryKeyTupleCodec.encode(largeBinary);

    assertThat(encodedString).startsWith("pkt:v2:");
    assertThat(encodedBinary).startsWith("pkt:v2:");
    assertThat(PrimaryKeyTupleCodec.decode(encodedString)).isEqualTo(largeString);
    assertThat(PrimaryKeyTupleCodec.decode(encodedBinary)).isEqualTo(largeBinary);
  }

  @Test
  void decodesLegacyV1PayloadAndRejectsTrailingBytesOnBothV1AndV2() throws Exception {
    ByteArrayOutputStream v1Buf = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(v1Buf)) {
      out.writeInt(1);
      out.writeUTF("id");
      out.writeUTF("INTEGER");
      out.writeUTF("42");
    }
    String validV1 =
        "pkt:v1:" + Base64.getUrlEncoder().withoutPadding().encodeToString(v1Buf.toByteArray());
    PrimaryKeyTuple expected =
        PrimaryKeyTuple.fromValues(
            List.of("id"), List.of(PrimaryKeyValue.fromLiteral(NeutralColumnType.INTEGER, "42")));
    assertThat(PrimaryKeyTupleCodec.decode(validV1)).isEqualTo(expected);

    v1Buf.write(0x7F);
    String v1WithTrailing =
        "pkt:v1:" + Base64.getUrlEncoder().withoutPadding().encodeToString(v1Buf.toByteArray());
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(v1WithTrailing))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("trailing");

    String validV2 = PrimaryKeyTupleCodec.encode(expected);
    byte[] v2Bytes = Base64.getUrlDecoder().decode(validV2.substring("pkt:v2:".length()));
    byte[] v2WithExtra = java.util.Arrays.copyOf(v2Bytes, v2Bytes.length + 1);
    v2WithExtra[v2WithExtra.length - 1] = 0x01;
    String v2WithTrailing =
        "pkt:v2:" + Base64.getUrlEncoder().withoutPadding().encodeToString(v2WithExtra);
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(v2WithTrailing))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("trailing");
  }

  @Test
  void rejectsV2FieldLengthExceedingRemainingPayloadOrDuplicateColumns() throws Exception {
    ByteArrayOutputStream oversizedLenBuf = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(oversizedLenBuf)) {
      out.writeInt(1);
      out.writeInt(Integer.MAX_VALUE);
      out.writeInt(0);
      out.writeInt(0);
    }
    String oversizedV2 =
        "pkt:v2:"
            + Base64.getUrlEncoder().withoutPadding().encodeToString(oversizedLenBuf.toByteArray());
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(oversizedV2))
        .isInstanceOf(IllegalArgumentException.class);

    ByteArrayOutputStream dupBuf = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(dupBuf)) {
      out.writeInt(2);
      out.writeUTF("id");
      out.writeUTF("INTEGER");
      out.writeUTF("1");
      out.writeUTF("id");
      out.writeUTF("INTEGER");
      out.writeUTF("2");
    }
    String dupV1 =
        "pkt:v1:" + Base64.getUrlEncoder().withoutPadding().encodeToString(dupBuf.toByteArray());
    assertThatThrownBy(() -> PrimaryKeyTupleCodec.decode(dupV1))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static String encodeRawCount(int count) throws Exception {
    return encodeRawCountWithPadding(count, 0);
  }

  private static String encodeRawCountWithPadding(int count, int trailingZeroBytes)
      throws Exception {
    ByteArrayOutputStream buf = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(buf)) {
      out.writeInt(count);
      for (int i = 0; i < trailingZeroBytes; i++) {
        out.writeByte(0);
      }
    }
    return "pkt:v1:" + Base64.getUrlEncoder().withoutPadding().encodeToString(buf.toByteArray());
  }
}
