package tokenbench;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;

/**
 * Content-Based Router.
 *
 * Exposes:
 *   GET  /health   -> 200 when ready
 *   POST /messages -> validates JSON body against a small schema and routes to a backend
 *                     origin based on the "messageType" field.
 *
 * The router is dependency-free: it uses the JDK's built-in HTTP server, HTTP client,
 * and a tiny JSON parser (below) that is only used to validate the request body.
 */
public final class App {

    static final int PORT = 57039;

    // messageType -> backend origin
    static final String ORDERS_BACKEND = "http://127.0.0.1:57040";
    static final String INVOICES_BACKEND = "http://127.0.0.1:57041";

    // Hop-by-hop headers plus a few request headers the JDK client will not let us set
    // and that must not be forwarded per the spec.
    private static final Set<String> STRIP_REQUEST_HEADERS = Set.of(
            "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
            "te", "trailer", "trailers", "transfer-encoding", "upgrade",
            "host", "content-length", "expect");

    private static final Set<String> STRIP_RESPONSE_HEADERS = Set.of(
            "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
            "te", "trailer", "trailers", "transfer-encoding", "upgrade",
            "content-length");

    private final HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .version(HttpClient.Version.HTTP_1_1)
            .build();

    public static void main(String[] args) throws Exception {
        new App().start();
    }

    void start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", PORT), 0);
        server.createContext("/health", this::handleHealth);
        server.createContext("/messages", this::handleMessages);
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        System.out.println("token-bench-target listening on port " + PORT);
    }

    private void handleHealth(HttpExchange ex) throws IOException {
        try {
            byte[] body = "{\"status\":\"ok\"}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, body.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(body);
            }
        } finally {
            ex.close();
        }
    }

    private void handleMessages(HttpExchange ex) throws IOException {
        try {
            byte[] rawBody = readAll(ex.getRequestBody());

            // Validate the body against the schema before contacting any backend.
            String backend = classify(rawBody);
            if (backend == null) {
                sendError(ex, 400, "invalid request");
                return;
            }

            relay(ex, backend, rawBody);
        } catch (Exception e) {
            // Any unexpected failure while relaying is surfaced as a 502.
            sendError(ex, 502, "bad gateway");
        } finally {
            ex.close();
        }
    }

    /**
     * Validates the raw body against the input schema and returns the backend origin,
     * or null if the request is invalid (invalid JSON or fails the schema).
     */
    static String classify(byte[] rawBody) {
        Object parsed;
        try {
            parsed = new Json(new String(rawBody, StandardCharsets.UTF_8)).parse();
        } catch (RuntimeException e) {
            return null; // invalid JSON
        }
        if (!(parsed instanceof Map)) {
            return null; // must be an object
        }
        Object messageType = ((Map<?, ?>) parsed).get("messageType");
        if (!(messageType instanceof String)) {
            return null; // required string
        }
        switch ((String) messageType) {
            case "order":
                return ORDERS_BACKEND;
            case "invoice":
                return INVOICES_BACKEND;
            default:
                return null; // not in enum
        }
    }

    private void relay(HttpExchange ex, String backendOrigin, byte[] rawBody) throws IOException, InterruptedException {
        String rawPath = ex.getRequestURI().getRawPath();
        String rawQuery = ex.getRequestURI().getRawQuery();
        String target = backendOrigin + rawPath + (rawQuery != null ? "?" + rawQuery : "");

        HttpRequest.Builder rb = HttpRequest.newBuilder()
                .uri(URI.create(target))
                .method(ex.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(rawBody));

        // Headers named by the Connection header are hop-by-hop and must not be forwarded.
        Set<String> connectionHop = connectionTokens(ex.getRequestHeaders().get("Connection"));

        // Forward end-to-end request headers only.
        for (Map.Entry<String, List<String>> h : ex.getRequestHeaders().entrySet()) {
            String name = h.getKey();
            if (name == null) {
                continue;
            }
            String lower = name.toLowerCase(Locale.ROOT);
            if (STRIP_REQUEST_HEADERS.contains(lower) || connectionHop.contains(lower)) {
                continue;
            }
            for (String value : h.getValue()) {
                try {
                    rb.header(name, value);
                } catch (IllegalArgumentException ignored) {
                    // Header disallowed by the client implementation; skip it.
                }
            }
        }

        HttpResponse<byte[]> resp = client.send(rb.build(), HttpResponse.BodyHandlers.ofByteArray());

        // Relay end-to-end response headers.
        Set<String> respConnectionHop = connectionTokens(resp.headers().allValues("Connection"));
        for (Map.Entry<String, List<String>> h : resp.headers().map().entrySet()) {
            String name = h.getKey();
            if (name == null || name.startsWith(":")) {
                continue;
            }
            String lower = name.toLowerCase(Locale.ROOT);
            if (STRIP_RESPONSE_HEADERS.contains(lower) || respConnectionHop.contains(lower)) {
                continue;
            }
            List<String> values = h.getValue();
            if (!values.isEmpty()) {
                ex.getResponseHeaders().put(name, List.copyOf(values));
            }
        }

        byte[] body = resp.body() != null ? resp.body() : new byte[0];
        ex.sendResponseHeaders(resp.statusCode(), body.length == 0 ? -1 : body.length);
        if (body.length > 0) {
            try (OutputStream os = ex.getResponseBody()) {
                os.write(body);
            }
        }
    }

    private void sendError(HttpExchange ex, int status, String message) throws IOException {
        byte[] body = ("{\"error\":\"" + message + "\"}").getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, body.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(body);
        }
    }

    /**
     * Returns the lower-cased set of header names listed in one or more Connection header
     * values (comma-separated tokens). These are hop-by-hop and must not be forwarded.
     */
    private static Set<String> connectionTokens(List<String> connectionValues) {
        if (connectionValues == null || connectionValues.isEmpty()) {
            return Set.of();
        }
        java.util.HashSet<String> tokens = new java.util.HashSet<>();
        for (String value : connectionValues) {
            if (value == null) {
                continue;
            }
            for (String token : value.split(",")) {
                String t = token.trim().toLowerCase(Locale.ROOT);
                if (!t.isEmpty()) {
                    tokens.add(t);
                }
            }
        }
        return tokens;
    }

    private static byte[] readAll(InputStream in) throws IOException {
        try (in) {
            return in.readAllBytes();
        }
    }

    // ------------------------------------------------------------------
    // Minimal, strict JSON parser (RFC 8259). Only used to validate input.
    // Throws on any malformed input or trailing content.
    // ------------------------------------------------------------------
    static final class Json {
        private final String s;
        private int i;

        Json(String s) {
            this.s = s;
        }

        Object parse() {
            skipWs();
            Object v = value();
            skipWs();
            if (i != s.length()) {
                throw new IllegalStateException("trailing content at " + i);
            }
            return v;
        }

        private Object value() {
            if (i >= s.length()) {
                throw new IllegalStateException("unexpected end");
            }
            char c = s.charAt(i);
            switch (c) {
                case '{': return object();
                case '[': return array();
                case '"': return string();
                case 't': case 'f': return bool();
                case 'n': return nul();
                default:
                    if (c == '-' || (c >= '0' && c <= '9')) {
                        return number();
                    }
                    throw new IllegalStateException("unexpected char '" + c + "' at " + i);
            }
        }

        private Map<String, Object> object() {
            expect('{');
            java.util.LinkedHashMap<String, Object> m = new java.util.LinkedHashMap<>();
            skipWs();
            if (peek() == '}') {
                i++;
                return m;
            }
            while (true) {
                skipWs();
                if (peek() != '"') {
                    throw new IllegalStateException("expected key string at " + i);
                }
                String key = string();
                skipWs();
                expect(':');
                skipWs();
                m.put(key, value());
                skipWs();
                char c = next();
                if (c == '}') {
                    return m;
                }
                if (c != ',') {
                    throw new IllegalStateException("expected ',' or '}' at " + (i - 1));
                }
            }
        }

        private List<Object> array() {
            expect('[');
            java.util.ArrayList<Object> list = new java.util.ArrayList<>();
            skipWs();
            if (peek() == ']') {
                i++;
                return list;
            }
            while (true) {
                skipWs();
                list.add(value());
                skipWs();
                char c = next();
                if (c == ']') {
                    return list;
                }
                if (c != ',') {
                    throw new IllegalStateException("expected ',' or ']' at " + (i - 1));
                }
            }
        }

        private String string() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (true) {
                if (i >= s.length()) {
                    throw new IllegalStateException("unterminated string");
                }
                char c = s.charAt(i++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (i >= s.length()) {
                        throw new IllegalStateException("bad escape");
                    }
                    char e = s.charAt(i++);
                    switch (e) {
                        case '"': sb.append('"'); break;
                        case '\\': sb.append('\\'); break;
                        case '/': sb.append('/'); break;
                        case 'b': sb.append('\b'); break;
                        case 'f': sb.append('\f'); break;
                        case 'n': sb.append('\n'); break;
                        case 'r': sb.append('\r'); break;
                        case 't': sb.append('\t'); break;
                        case 'u':
                            if (i + 4 > s.length()) {
                                throw new IllegalStateException("bad unicode escape");
                            }
                            sb.append((char) Integer.parseInt(s.substring(i, i + 4), 16));
                            i += 4;
                            break;
                        default:
                            throw new IllegalStateException("bad escape '\\" + e + "'");
                    }
                } else if (c < 0x20) {
                    throw new IllegalStateException("control char in string");
                } else {
                    sb.append(c);
                }
            }
        }

        private Double number() {
            int start = i;
            if (peek() == '-') {
                i++;
            }
            if (peek() == '0') {
                i++;
            } else if (peek() >= '1' && peek() <= '9') {
                while (isDigit(peek())) {
                    i++;
                }
            } else {
                throw new IllegalStateException("invalid number at " + i);
            }
            if (peek() == '.') {
                i++;
                if (!isDigit(peek())) {
                    throw new IllegalStateException("invalid fraction at " + i);
                }
                while (isDigit(peek())) {
                    i++;
                }
            }
            if (peek() == 'e' || peek() == 'E') {
                i++;
                if (peek() == '+' || peek() == '-') {
                    i++;
                }
                if (!isDigit(peek())) {
                    throw new IllegalStateException("invalid exponent at " + i);
                }
                while (isDigit(peek())) {
                    i++;
                }
            }
            return Double.parseDouble(s.substring(start, i));
        }

        private Boolean bool() {
            if (s.startsWith("true", i)) {
                i += 4;
                return Boolean.TRUE;
            }
            if (s.startsWith("false", i)) {
                i += 5;
                return Boolean.FALSE;
            }
            throw new IllegalStateException("invalid literal at " + i);
        }

        private Object nul() {
            if (s.startsWith("null", i)) {
                i += 4;
                return null;
            }
            throw new IllegalStateException("invalid literal at " + i);
        }

        private void expect(char c) {
            if (next() != c) {
                throw new IllegalStateException("expected '" + c + "' at " + (i - 1));
            }
        }

        private char next() {
            if (i >= s.length()) {
                throw new IllegalStateException("unexpected end");
            }
            return s.charAt(i++);
        }

        private char peek() {
            return i < s.length() ? s.charAt(i) : '\0';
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

        private static boolean isDigit(char c) {
            return c >= '0' && c <= '9';
        }
    }
}
