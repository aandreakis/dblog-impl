package io.github.aandreakis.dblog.controlplane.http;

import io.github.aandreakis.dblog.core.model.ImmutableRowImage;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

final class JsonCodec {
  private JsonCodec() {}

  static String encode(Object value) {
    StringBuilder builder = new StringBuilder();
    appendValue(builder, value);
    return builder.toString();
  }

  static Object parse(String json) {
    return new Parser(json).parseDocument();
  }

  private static void appendValue(StringBuilder builder, Object value) {
    if (value == null) {
      builder.append("null");
      return;
    }
    if (value instanceof String string) {
      appendString(builder, string);
      return;
    }
    if (value instanceof Double doubleValue) {
      if (Double.isFinite(doubleValue)) {
        builder.append(doubleValue);
      } else {
        appendString(builder, Double.toString(doubleValue));
      }
      return;
    }
    if (value instanceof Float floatValue) {
      if (Float.isFinite(floatValue)) {
        builder.append(floatValue);
      } else {
        appendString(builder, Float.toString(floatValue));
      }
      return;
    }
    if (value instanceof Number || value instanceof Boolean) {
      builder.append(String.valueOf(value));
      return;
    }
    if (value instanceof byte[] bytes) {
      appendString(builder, "hex:" + HexFormat.of().formatHex(bytes));
      return;
    }
    if (value instanceof ImmutableRowImage rowImage) {
      builder.append('{');
      boolean[] first = {true};
      rowImage.forEach(
          (column, columnValue) -> {
            if (!first[0]) {
              builder.append(',');
            }
            appendString(builder, column);
            builder.append(':');
            appendValue(builder, columnValue);
            first[0] = false;
          });
      builder.append('}');
      return;
    }
    if (value instanceof Map<?, ?> map) {
      builder.append('{');
      boolean first = true;
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        if (!first) {
          builder.append(',');
        }
        appendString(builder, String.valueOf(entry.getKey()));
        builder.append(':');
        appendValue(builder, entry.getValue());
        first = false;
      }
      builder.append('}');
      return;
    }
    if (value instanceof List<?> list) {
      builder.append('[');
      boolean first = true;
      for (Object element : list) {
        if (!first) {
          builder.append(',');
        }
        appendValue(builder, element);
        first = false;
      }
      builder.append(']');
      return;
    }
    appendString(builder, String.valueOf(value));
  }

  private static void appendString(StringBuilder builder, String value) {
    builder.append('"');
    for (int index = 0; index < value.length(); index++) {
      char ch = value.charAt(index);
      switch (ch) {
        case '"' -> builder.append("\\\"");
        case '\\' -> builder.append("\\\\");
        case '\b' -> builder.append("\\b");
        case '\f' -> builder.append("\\f");
        case '\n' -> builder.append("\\n");
        case '\r' -> builder.append("\\r");
        case '\t' -> builder.append("\\t");
        default -> {
          if (ch < 0x20) {
            builder.append(String.format("\\u%04x", (int) ch));
          } else {
            builder.append(ch);
          }
        }
      }
    }
    builder.append('"');
  }

  private static final class Parser {
    /**
     * Hard cap on the nesting depth of arrays and objects the parser will enter.
     *
     * <p>The parser is intentionally recursive for readability; unbounded nesting would let a
     * caller inside the loopback control plane blow the handler thread's stack with an
     * 80 KB payload (well under {@code max-request-body-bytes}), killing the exchange mid-parse
     * with a {@link StackOverflowError} and leaving the client with a socket hang up. Real
     * control-plane requests are 3-4 levels deep; 64 is ~16× that headroom and any genuine
     * DBLog payload beyond it is either a bug or adversarial.
     *
     * <p>Exceeding the cap surfaces as {@link IllegalArgumentException}, which the HTTP layer
     * already maps to {@code 400 bad_request} — matching the failure mode of every other
     * malformed-body rejection rather than a connection drop.
     */
    private static final int MAX_NESTING_DEPTH = 64;
    private static final Pattern RFC8259_NUMBER =
        Pattern.compile("-?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?(?:[eE][+-]?[0-9]+)?");

    private final String json;
    private int index;
    private int depth;

    private Parser(String json) {
      this.json = Objects.requireNonNull(json, "json");
    }

    private void enterNesting() {
      depth++;
      if (depth > MAX_NESTING_DEPTH) {
        throw new IllegalArgumentException(
            "JSON nesting depth exceeds limit of " + MAX_NESTING_DEPTH);
      }
    }

    private void exitNesting() {
      depth--;
    }

    private Object parseDocument() {
      Object value = parseValue();
      skipWhitespace();
      if (index != json.length()) {
        throw new IllegalArgumentException("unexpected trailing JSON content");
      }
      return value;
    }

    private Object parseValue() {
      skipWhitespace();
      if (index >= json.length()) {
        throw new IllegalArgumentException("unexpected end of JSON");
      }
      char ch = json.charAt(index);
      return switch (ch) {
        case '{' -> parseObject();
        case '[' -> parseArray();
        case '"' -> parseString();
        case 't' -> parseLiteral("true", Boolean.TRUE);
        case 'f' -> parseLiteral("false", Boolean.FALSE);
        case 'n' -> parseLiteral("null", null);
        default -> parseNumber();
      };
    }

    private Map<String, Object> parseObject() {
      enterNesting();
      try {
        LinkedHashMap<String, Object> map = new LinkedHashMap<>();
        expect('{');
        skipWhitespace();
        if (peek('}')) {
          expect('}');
          return map;
        }
        while (true) {
          String key = parseString();
          skipWhitespace();
          expect(':');
          Object value = parseValue();
          map.put(key, value);
          skipWhitespace();
          if (peek('}')) {
            expect('}');
            return map;
          }
          expect(',');
        }
      } finally {
        exitNesting();
      }
    }

    private List<Object> parseArray() {
      enterNesting();
      try {
        List<Object> list = new ArrayList<>();
        expect('[');
        skipWhitespace();
        if (peek(']')) {
          expect(']');
          return list;
        }
        while (true) {
          list.add(parseValue());
          skipWhitespace();
          if (peek(']')) {
            expect(']');
            return list;
          }
          expect(',');
        }
      } finally {
        exitNesting();
      }
    }

    private String parseString() {
      expect('"');
      StringBuilder builder = new StringBuilder();
      while (index < json.length()) {
        char ch = json.charAt(index++);
        if (ch == '"') {
          return builder.toString();
        }
        if (ch == '\\') {
          if (index >= json.length()) {
            throw new IllegalArgumentException("unterminated escape");
          }
          char escaped = json.charAt(index++);
          switch (escaped) {
            case '"', '\\', '/' -> builder.append(escaped);
            case 'b' -> builder.append('\b');
            case 'f' -> builder.append('\f');
            case 'n' -> builder.append('\n');
            case 'r' -> builder.append('\r');
            case 't' -> builder.append('\t');
            case 'u' -> {
              char decoded = parseUnicodeEscapeCodeUnit();
              if (Character.isLowSurrogate(decoded)) {
                throw new IllegalArgumentException(
                    "unpaired UTF-16 low surrogate in JSON string");
              }
              if (Character.isHighSurrogate(decoded)) {
                if (index + 6 > json.length()
                    || json.charAt(index) != '\\'
                    || json.charAt(index + 1) != 'u') {
                  throw new IllegalArgumentException(
                      "unpaired UTF-16 high surrogate in JSON string");
                }
                index += 2;
                char low = parseUnicodeEscapeCodeUnit();
                if (!Character.isLowSurrogate(low)) {
                  throw new IllegalArgumentException(
                      "unpaired UTF-16 high surrogate in JSON string");
                }
                builder.append(decoded).append(low);
              } else {
                builder.append(decoded);
              }
            }
            default -> throw new IllegalArgumentException("unsupported escape: \\" + escaped);
          }
        } else if (ch < 0x20) {
          throw new IllegalArgumentException(
              String.format("unescaped control character 0x%02x in JSON string", (int) ch));
        } else if (Character.isLowSurrogate(ch)) {
          throw new IllegalArgumentException("unpaired UTF-16 low surrogate in JSON string");
        } else if (Character.isHighSurrogate(ch)) {
          if (index >= json.length() || !Character.isLowSurrogate(json.charAt(index))) {
            throw new IllegalArgumentException("unpaired UTF-16 high surrogate in JSON string");
          }
          builder.append(ch).append(json.charAt(index++));
        } else {
          builder.append(ch);
        }
      }
      throw new IllegalArgumentException("unterminated string");
    }

    private char parseUnicodeEscapeCodeUnit() {
      if (index + 4 > json.length()) {
        throw new IllegalArgumentException("unterminated unicode escape");
      }
      int codeUnit = 0;
      for (int offset = 0; offset < 4; offset++) {
        int digit = asciiHexDigit(json.charAt(index + offset));
        if (digit < 0) {
          throw new IllegalArgumentException(
              "invalid unicode escape: \\u" + json.substring(index, index + 4));
        }
        codeUnit = (codeUnit << 4) | digit;
      }
      index += 4;
      return (char) codeUnit;
    }

    private Object parseLiteral(String expected, Object value) {
      if (!json.startsWith(expected, index)) {
        throw new IllegalArgumentException("expected " + expected);
      }
      index += expected.length();
      return value;
    }

    private Number parseNumber() {
      int start = index;
      while (index < json.length()) {
        char ch = json.charAt(index);
        if ((ch >= '0' && ch <= '9') || ch == '-' || ch == '+' || ch == '.' || ch == 'e' || ch == 'E') {
          index++;
        } else {
          break;
        }
      }
      String token = json.substring(start, index);
      if (!RFC8259_NUMBER.matcher(token).matches()) {
        throw new IllegalArgumentException("invalid JSON number: " + token);
      }
      if (token.contains(".") || token.contains("e") || token.contains("E")) {
        double parsed = Double.parseDouble(token);
        if (!Double.isFinite(parsed)) {
          throw new IllegalArgumentException(
              "JSON number overflows finite double range: " + token);
        }
        return parsed;
      }
      return Long.parseLong(token);
    }

    private void expect(char expected) {
      skipWhitespace();
      if (index >= json.length() || json.charAt(index) != expected) {
        throw new IllegalArgumentException("expected '" + expected + "'");
      }
      index++;
    }

    private boolean peek(char expected) {
      skipWhitespace();
      return index < json.length() && json.charAt(index) == expected;
    }

    private void skipWhitespace() {
      while (index < json.length() && Character.isWhitespace(json.charAt(index))) {
        index++;
      }
    }

    private static int asciiHexDigit(char ch) {
      if (ch >= '0' && ch <= '9') {
        return ch - '0';
      }
      if (ch >= 'a' && ch <= 'f') {
        return 10 + (ch - 'a');
      }
      if (ch >= 'A' && ch <= 'F') {
        return 10 + (ch - 'A');
      }
      return -1;
    }
  }
}
