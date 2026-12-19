package com.polyglotfactory.walguard;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Minimal, strict, zero-dependency JSON serializer/parser for flat objects and string maps.
 */
public final class JsonMini {

    private JsonMini() {
    }

    public static String quote(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder(value.length() + 2);
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb.toString();
    }

    public static String formatDouble(double value) {
        if (!Double.isFinite(value)) {
            return "0.0";
        }
        return String.format(Locale.ROOT, "%.4f", value);
    }

    public static String formatStringMap(Map<String, String> map) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, String> entry : map.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append(quote(entry.getKey())).append(':').append(quote(entry.getValue()));
        }
        sb.append('}');
        return sb.toString();
    }

    /**
     * Parses a JSON object into a LinkedHashMap preserving field order.
     * Values are returned as String, Long, Double, Boolean, null, or Map&lt;String, Object&gt;.
     */
    public static Map<String, Object> parseObject(String json) {
        if (json == null) {
            throw new IllegalArgumentException("JSON input must not be null");
        }
        Parser parser = new Parser(json);
        parser.skipWhitespace();
        Map<String, Object> obj = parser.readObject();
        parser.skipWhitespace();
        if (!parser.eof()) {
            throw new IllegalArgumentException("Unexpected trailing characters at offset " + parser.pos);
        }
        return obj;
    }

    public static String requireString(Map<String, Object> obj, String field) {
        Object val = obj.get(field);
        if (!(val instanceof String s)) {
            throw new IllegalArgumentException("Field '" + field + "' must be a string");
        }
        return s;
    }

    public static long requireLong(Map<String, Object> obj, String field) {
        Object val = obj.get(field);
        if (val instanceof Long l) {
            return l;
        }
        if (val instanceof Number n) {
            double d = n.doubleValue();
            if (Double.isFinite(d) && Math.rint(d) == d) {
                return (long) d;
            }
        }
        throw new IllegalArgumentException("Field '" + field + "' must be an integer");
    }

    public static boolean optionalBoolean(Map<String, Object> obj, String field, boolean defaultValue) {
        if (!obj.containsKey(field) || obj.get(field) == null) {
            return defaultValue;
        }
        Object val = obj.get(field);
        if (val instanceof Boolean b) {
            return b;
        }
        throw new IllegalArgumentException("Field '" + field + "' must be a boolean");
    }

    private static final class Parser {
        private final String input;
        private int pos;

        Parser(String input) {
            this.input = input;
        }

        boolean eof() {
            return pos >= input.length();
        }

        void skipWhitespace() {
            while (!eof()) {
                char c = input.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        Map<String, Object> readObject() {
            expect('{');
            skipWhitespace();
            Map<String, Object> map = new LinkedHashMap<>();
            if (!eof() && input.charAt(pos) == '}') {
                pos++;
                return map;
            }
            while (true) {
                skipWhitespace();
                String key = readString();
                skipWhitespace();
                expect(':');
                skipWhitespace();
                Object value = readValue();
                if (map.containsKey(key)) {
                    throw new IllegalArgumentException("Duplicate JSON key '" + key + "'");
                }
                map.put(key, value);
                skipWhitespace();
                if (eof()) {
                    throw new IllegalArgumentException("Unterminated JSON object");
                }
                char c = input.charAt(pos++);
                if (c == '}') {
                    return map;
                }
                if (c != ',') {
                    throw new IllegalArgumentException("Expected ',' or '}' at offset " + (pos - 1));
                }
            }
        }

        Object readValue() {
            if (eof()) {
                throw new IllegalArgumentException("Unexpected end of JSON input");
            }
            char c = input.charAt(pos);
            if (c == '"') {
                return readString();
            }
            if (c == '{') {
                return readObject();
            }
            if (c == 't') {
                expectLiteral("true");
                return Boolean.TRUE;
            }
            if (c == 'f') {
                expectLiteral("false");
                return Boolean.FALSE;
            }
            if (c == 'n') {
                expectLiteral("null");
                return null;
            }
            if (c == '-' || (c >= '0' && c <= '9')) {
                return readNumber();
            }
            throw new IllegalArgumentException("Unsupported or invalid JSON token at offset " + pos);
        }

        String readString() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (!eof()) {
                char c = input.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c < 0x20) {
                    throw new IllegalArgumentException("Unescaped control character in JSON string");
                }
                if (c == '\\') {
                    if (eof()) {
                        throw new IllegalArgumentException("Unterminated escape sequence");
                    }
                    char esc = input.charAt(pos++);
                    switch (esc) {
                        case '"' -> sb.append('"');
                        case '\\' -> sb.append('\\');
                        case '/' -> sb.append('/');
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > input.length()) {
                                throw new IllegalArgumentException("Incomplete unicode escape");
                            }
                            String hex = input.substring(pos, pos + 4);
                            try {
                                sb.append((char) Integer.parseInt(hex, 16));
                            } catch (NumberFormatException ex) {
                                throw new IllegalArgumentException("Invalid unicode escape: \\u" + hex, ex);
                            }
                            pos += 4;
                        }
                        default -> throw new IllegalArgumentException("Invalid escape character: \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        Number readNumber() {
            int start = pos;
            if (input.charAt(pos) == '-') {
                pos++;
            }
            if (eof() || !isDigit(input.charAt(pos))) {
                throw new IllegalArgumentException("Invalid JSON number at offset " + start);
            }
            if (input.charAt(pos) == '0') {
                pos++;
            } else {
                while (!eof() && isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            boolean isFloat = false;
            if (!eof() && input.charAt(pos) == '.') {
                isFloat = true;
                pos++;
                if (eof() || !isDigit(input.charAt(pos))) {
                    throw new IllegalArgumentException("Invalid fractional JSON number at offset " + start);
                }
                while (!eof() && isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            if (!eof() && (input.charAt(pos) == 'e' || input.charAt(pos) == 'E')) {
                isFloat = true;
                pos++;
                if (!eof() && (input.charAt(pos) == '+' || input.charAt(pos) == '-')) {
                    pos++;
                }
                if (eof() || !isDigit(input.charAt(pos))) {
                    throw new IllegalArgumentException("Invalid exponent in JSON number at offset " + start);
                }
                while (!eof() && isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            String token = input.substring(start, pos);
            try {
                if (isFloat) {
                    return Double.parseDouble(token);
                }
                return Long.parseLong(token);
            } catch (NumberFormatException ex) {
                throw new IllegalArgumentException("Numeric overflow in JSON number: " + token, ex);
            }
        }

        private void expect(char expected) {
            if (eof() || input.charAt(pos) != expected) {
                throw new IllegalArgumentException("Expected '" + expected + "' at offset " + pos);
            }
            pos++;
        }

        private void expectLiteral(String literal) {
            if (!input.startsWith(literal, pos)) {
                throw new IllegalArgumentException("Expected '" + literal + "' at offset " + pos);
            }
            pos += literal.length();
        }

        private static boolean isDigit(char c) {
            return c >= '0' && c <= '9';
        }
    }
}
