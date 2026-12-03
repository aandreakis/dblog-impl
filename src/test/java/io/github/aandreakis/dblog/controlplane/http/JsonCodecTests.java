package io.github.aandreakis.dblog.controlplane.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JsonCodecTests {
  private static final ObjectMapper JACKSON = new ObjectMapper();

  @Test
  void acceptsNestingAtTheExactDepthLimit() {
    // 64 is the parser's hard cap (see JsonCodec.Parser.MAX_NESTING_DEPTH). A payload nested
    // exactly at the limit must still parse — crossing is what fails closed, not arriving.
    String atLimit = nestedObject(64);

    Object parsed = JsonCodec.parse(atLimit);

    assertThat(deepestValue(parsed)).isNull();
    assertThat(nestedDepth(parsed)).isEqualTo(64);
  }

  @Test
  void rejectsNestingJustPastTheDepthLimitWithBadRequestShape() {
    // One level deeper than the cap must fail with IllegalArgumentException — the HTTP
    // layer maps that to 400 bad_request, matching every other malformed-body rejection.
    // Without the depth cap a comparable payload (thousands deep) would StackOverflowError
    // on the handler thread and the client would see a connection drop.
    String overLimit = nestedObject(65);

    assertThatThrownBy(() -> JsonCodec.parse(overLimit))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("nesting depth exceeds limit");
  }

  @Test
  void rejectsVeryDeepNestingThatWouldOtherwiseStackOverflow() {
    // Full repro of the original review-report finding: ~10 000 levels of nested objects
    // in well under 1 MiB. Before the cap this blew the thread stack. The cap turns it
    // into a clean IllegalArgumentException at level 65.
    String veryDeep = nestedObject(10_000);

    assertThatThrownBy(() -> JsonCodec.parse(veryDeep))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("nesting depth exceeds limit");
  }

  @Test
  void acceptsFlatArraysWithManyElementsBecauseOnlyNestingCountsAgainstTheCap() {
    // A 10 000-element flat array uses only one level of nesting. The cap is on structural
    // nesting depth, not element count; legitimate primaryKeyLiterals batches must still
    // parse even when the caller sends thousands of keys.
    StringBuilder flat = new StringBuilder("[");
    for (int i = 0; i < 10_000; i++) {
      if (i > 0) flat.append(',');
      flat.append(i);
    }
    flat.append(']');

    Object parsed = JsonCodec.parse(flat.toString());

    assertThat(parsed).isInstanceOf(List.class);
    assertThat(((List<?>) parsed)).hasSize(10_000);
  }

  @Test
  void countsArrayAndObjectFramesAgainstTheSameDepthBudget() {
    // The cap must cover BOTH constructors symmetrically — an attacker could otherwise
    // alternate [{[{...}]}] to bypass a per-type counter. Here 32 pairs = 64 levels and
    // sits exactly at the limit; 33 pairs = 66 levels is rejected.
    String atLimit = alternatingArrayObject(32);
    String pastLimit = alternatingArrayObject(33);

    Object parsed = JsonCodec.parse(atLimit);
    assertThat(parsed).isInstanceOf(List.class);

    assertThatThrownBy(() -> JsonCodec.parse(pastLimit))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("nesting depth exceeds limit");
  }

  @Test
  void typicalControlPlaneRequestsAreNowhereNearTheCap() {
    // Regression guard for a routine primary-keys repair request: 4 structural levels
    // (object > table-object, array-of-strings). The cap leaves generous headroom for
    // real DBLog payloads; accidentally tightening it would break this shape.
    String payload =
        "{\"scope\":\"PRIMARY_KEYS\","
            + "\"table\":{\"databaseName\":\"src\",\"schemaName\":\"app\",\"tableName\":\"t\"},"
            + "\"primaryKeyLiterals\":[\"1\",\"2\",\"3\"]}";

    @SuppressWarnings("unchecked")
    Map<String, Object> parsed = (Map<String, Object>) JsonCodec.parse(payload);

    assertThat(parsed).containsEntry("scope", "PRIMARY_KEYS");
    assertThat(parsed).containsKey("table");
    assertThat(parsed).containsKey("primaryKeyLiterals");
  }

  @Test
  void encodesNonFiniteDoublesAndFloatsAsValidJsonStrings() throws Exception {
    LinkedHashMap<String, Object> payload = new LinkedHashMap<>();
    payload.put("doubleNaN", Double.NaN);
    payload.put("doublePosInf", Double.POSITIVE_INFINITY);
    payload.put("doubleNegInf", Double.NEGATIVE_INFINITY);
    payload.put("floatNaN", Float.NaN);
    payload.put("floatPosInf", Float.POSITIVE_INFINITY);
    payload.put("floatNegInf", Float.NEGATIVE_INFINITY);
    payload.put("finiteDouble", 1.5d);
    payload.put("finiteFloat", 2.5f);

    String encoded = JsonCodec.encode(payload);
    JsonNode tree = JACKSON.readTree(encoded);

    assertThat(tree.path("doubleNaN").asText()).isEqualTo("NaN");
    assertThat(tree.path("doublePosInf").asText()).isEqualTo("Infinity");
    assertThat(tree.path("doubleNegInf").asText()).isEqualTo("-Infinity");
    assertThat(tree.path("floatNaN").asText()).isEqualTo("NaN");
    assertThat(tree.path("floatPosInf").asText()).isEqualTo("Infinity");
    assertThat(tree.path("floatNegInf").asText()).isEqualTo("-Infinity");
    assertThat(tree.path("finiteDouble").isNumber()).isTrue();
    assertThat(tree.path("finiteDouble").asDouble()).isEqualTo(1.5d);
    assertThat(tree.path("finiteFloat").isNumber()).isTrue();
    assertThat(tree.path("finiteFloat").asDouble()).isEqualTo(2.5d);
  }

  @Test
  void rejectsSignedAndNonAsciiHexUnicodeEscapes() {
    assertThatThrownBy(() -> JsonCodec.parse("\"\\u-001\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"\\u+001\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"\\u 001\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"\\u001g\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"\\u\u0660\u0661\u0662\u0663\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"\\u12\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"\\u"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"\\u123G\""))
        .isInstanceOf(IllegalArgumentException.class);

    assertThat(JsonCodec.parse("\"\\u0041\\u00e9\\u00E9\"")).isEqualTo("A\u00e9\u00e9");
    assertThat(JsonCodec.parse("\"\\uD83D\\uDE00\"")).isEqualTo("\uD83D\uDE00");
  }

  @Test
  void rejectsUnescapedControlCharactersInJsonStrings() {
    assertThatThrownBy(() -> JsonCodec.parse("\"hello\nworld\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"hello\rworld\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"hello\tworld\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"hello\u0000world\""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JsonCodec.parse("\"hello\u001fworld\""))
        .isInstanceOf(IllegalArgumentException.class);

    assertThat(JsonCodec.parse("\"hello\\n\\r\\t\\u0000\\u001fworld\""))
        .isEqualTo("hello\n\r\t\u0000\u001fworld");
  }

  @Test
  void encodesImmutableRowImageAsJsonObjectAndByteArrayAsDeterministicHex() throws Exception {
    LinkedHashMap<String, Object> row = new LinkedHashMap<>();
    row.put("id", new byte[] {0x0A, (byte) 0xFF});
    row.put("seq", 42L);
    ImmutableRowImage image = ImmutableRowImage.of(row);

    String encoded = JsonCodec.encode(Map.of("pk", image, "raw", new byte[] {0x00, 0x0B}));
    JsonNode tree = JACKSON.readTree(encoded);

    assertThat(tree.path("pk").isObject()).isTrue();
    assertThat(tree.path("pk").path("id").asText()).isEqualTo("hex:0aff");
    assertThat(tree.path("pk").path("seq").asLong()).isEqualTo(42L);
    assertThat(tree.path("raw").asText()).isEqualTo("hex:000b");
    assertThat(encoded).doesNotContain("[B@");
  }

  @Test
  void enforcesStrictRfc8259NumbersAndRejectsNonFiniteOverflow() {
    assertThat(JsonCodec.parse("0")).isEqualTo(0L);
    assertThat(JsonCodec.parse("-0")).isEqualTo(0L);
    assertThat(JsonCodec.parse("42")).isEqualTo(42L);
    assertThat(JsonCodec.parse("-42")).isEqualTo(-42L);
    assertThat(JsonCodec.parse("0.5")).isEqualTo(0.5d);
    assertThat(JsonCodec.parse("-0.25")).isEqualTo(-0.25d);
    assertThat(JsonCodec.parse("1e10")).isEqualTo(1e10d);
    assertThat(JsonCodec.parse("1.25E-3")).isEqualTo(1.25e-3d);
    assertThat(JsonCodec.parse("1e+0")).isEqualTo(1.0d);

    for (String invalid :
        List.of("1E+70000", "-1E+70000", "+1", "01", "-01", "1.", ".5", "1e", "1e+", "-")) {
      assertThatThrownBy(() -> JsonCodec.parse(invalid))
          .as("Expected RFC 8259 rejection for number token %s", invalid)
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void rejectsUnpairedUtf16SurrogatesWhileAcceptingValidSurrogatePairs() {
    assertThat(JsonCodec.parse("\"\\uD83D\\uDE00\"")).isEqualTo("\uD83D\uDE00");
    assertThat(JsonCodec.parse("\"\uD83D\uDE00\"")).isEqualTo("\uD83D\uDE00");

    for (String invalid :
        List.of(
            "\"\\uD800\"",
            "\"\\uDBFF\"",
            "\"\\uDC00\"",
            "\"\\uDFFF\"",
            "\"\\uD83Dabc\"",
            "\"\\uD83D\\u0041\"",
            "\"\\uD83D\\uD83D\\uDE00\"",
            "\"\\uDE00\\uD83D\"",
            "\"" + '\uD800' + "\"",
            "\"" + '\uDC00' + "\"",
            "\"" + '\uD83D' + "x\"")) {
      assertThatThrownBy(() -> JsonCodec.parse(invalid))
          .as("Expected unpaired surrogate rejection for %s", invalid)
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  private static String nestedObject(int depth) {
    StringBuilder opens = new StringBuilder();
    StringBuilder closes = new StringBuilder();
    for (int i = 0; i < depth; i++) {
      opens.append("{\"a\":");
      closes.append('}');
    }
    return opens.append("null").append(closes).toString();
  }

  private static String alternatingArrayObject(int pairs) {
    StringBuilder opens = new StringBuilder();
    StringBuilder closes = new StringBuilder();
    for (int i = 0; i < pairs; i++) {
      opens.append("[{\"a\":");
      closes.append("}]");
    }
    return opens.append("null").append(closes).toString();
  }

  private static Object deepestValue(Object node) {
    while (node instanceof Map<?, ?> map) {
      node = map.values().iterator().next();
    }
    return node;
  }

  private static int nestedDepth(Object node) {
    int depth = 0;
    while (node instanceof Map<?, ?> map && !map.isEmpty()) {
      depth++;
      node = map.values().iterator().next();
    }
    return depth;
  }
}
