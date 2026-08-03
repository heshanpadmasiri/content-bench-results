package tokenbench;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A minimal, dependency-free JSON parser (RFC 8259) sufficient for validating
 * incoming request bodies. It produces a generic object graph:
 *   object  -> Map&lt;String,Object&gt;
 *   array   -> List&lt;Object&gt;
 *   string  -> String
 *   number  -> Double
 *   boolean -> Boolean
 *   null    -> null
 * Malformed input throws {@link JsonException}.
 */
public final class Json {

    public static final class JsonException extends RuntimeException {
        public JsonException(String message) {
            super(message);
        }
    }

    private final String s;
    private int i;

    private Json(String s) {
        this.s = s;
    }

    /** Parse a complete JSON document, rejecting trailing garbage. */
    public static Object parse(String text) {
        Json p = new Json(text);
        p.skipWs();
        Object value = p.parseValue();
        p.skipWs();
        if (p.i != p.s.length()) {
            throw new JsonException("Trailing content after JSON value at index " + p.i);
        }
        return value;
    }

    private Object parseValue() {
        if (i >= s.length()) {
            throw new JsonException("Unexpected end of input");
        }
        char c = s.charAt(i);
        switch (c) {
            case '{':
                return parseObject();
            case '[':
                return parseArray();
            case '"':
                return parseString();
            case 't':
            case 'f':
                return parseBoolean();
            case 'n':
                return parseNull();
            default:
                if (c == '-' || (c >= '0' && c <= '9')) {
                    return parseNumber();
                }
                throw new JsonException("Unexpected character '" + c + "' at index " + i);
        }
    }

    private Map<String, Object> parseObject() {
        expect('{');
        Map<String, Object> map = new LinkedHashMap<>();
        skipWs();
        if (peek() == '}') {
            i++;
            return map;
        }
        while (true) {
            skipWs();
            if (peek() != '"') {
                throw new JsonException("Expected string key at index " + i);
            }
            String key = parseString();
            skipWs();
            expect(':');
            skipWs();
            Object value = parseValue();
            map.put(key, value);
            skipWs();
            char c = next();
            if (c == '}') {
                return map;
            }
            if (c != ',') {
                throw new JsonException("Expected ',' or '}' at index " + (i - 1));
            }
        }
    }

    private List<Object> parseArray() {
        expect('[');
        List<Object> list = new ArrayList<>();
        skipWs();
        if (peek() == ']') {
            i++;
            return list;
        }
        while (true) {
            skipWs();
            list.add(parseValue());
            skipWs();
            char c = next();
            if (c == ']') {
                return list;
            }
            if (c != ',') {
                throw new JsonException("Expected ',' or ']' at index " + (i - 1));
            }
        }
    }

    private String parseString() {
        expect('"');
        StringBuilder sb = new StringBuilder();
        while (true) {
            if (i >= s.length()) {
                throw new JsonException("Unterminated string");
            }
            char c = s.charAt(i++);
            if (c == '"') {
                return sb.toString();
            }
            if (c == '\\') {
                if (i >= s.length()) {
                    throw new JsonException("Unterminated escape");
                }
                char e = s.charAt(i++);
                switch (e) {
                    case '"':  sb.append('"');  break;
                    case '\\': sb.append('\\'); break;
                    case '/':  sb.append('/');  break;
                    case 'b':  sb.append('\b'); break;
                    case 'f':  sb.append('\f'); break;
                    case 'n':  sb.append('\n'); break;
                    case 'r':  sb.append('\r'); break;
                    case 't':  sb.append('\t'); break;
                    case 'u':
                        if (i + 4 > s.length()) {
                            throw new JsonException("Invalid unicode escape");
                        }
                        String hex = s.substring(i, i + 4);
                        try {
                            sb.append((char) Integer.parseInt(hex, 16));
                        } catch (NumberFormatException nfe) {
                            throw new JsonException("Invalid unicode escape '" + hex + "'");
                        }
                        i += 4;
                        break;
                    default:
                        throw new JsonException("Invalid escape '\\" + e + "'");
                }
            } else if (c < 0x20) {
                throw new JsonException("Unescaped control character in string");
            } else {
                sb.append(c);
            }
        }
    }

    private Boolean parseBoolean() {
        if (s.startsWith("true", i)) {
            i += 4;
            return Boolean.TRUE;
        }
        if (s.startsWith("false", i)) {
            i += 5;
            return Boolean.FALSE;
        }
        throw new JsonException("Invalid literal at index " + i);
    }

    private Object parseNull() {
        if (s.startsWith("null", i)) {
            i += 4;
            return null;
        }
        throw new JsonException("Invalid literal at index " + i);
    }

    private Double parseNumber() {
        int start = i;
        if (peek() == '-') {
            i++;
        }
        while (i < s.length() && isNumberChar(s.charAt(i))) {
            i++;
        }
        String num = s.substring(start, i);
        try {
            return Double.parseDouble(num);
        } catch (NumberFormatException nfe) {
            throw new JsonException("Invalid number '" + num + "'");
        }
    }

    private static boolean isNumberChar(char c) {
        return (c >= '0' && c <= '9') || c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-';
    }

    private void skipWs() {
        while (i < s.length()) {
            char c = s.charAt(i);
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                i++;
            } else {
                break;
            }
        }
    }

    private char peek() {
        if (i >= s.length()) {
            throw new JsonException("Unexpected end of input");
        }
        return s.charAt(i);
    }

    private char next() {
        if (i >= s.length()) {
            throw new JsonException("Unexpected end of input");
        }
        return s.charAt(i++);
    }

    private void expect(char c) {
        if (i >= s.length() || s.charAt(i) != c) {
            throw new JsonException("Expected '" + c + "' at index " + i);
        }
        i++;
    }
}
