package tokenbench;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.Headers;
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
 * Exposes an HTTP server on port 57475 with:
 *   - GET  /health   -> 200 readiness probe
 *   - POST /messages -> routes by JSON "messageType" to a backend origin
 *
 * Routing:
 *   messageType "order"   -> http://127.0.0.1:57476
 *   messageType "invoice" -> http://127.0.0.1:57477
 */
public class App {

    private static final int LISTEN_PORT = 57475;

    private static final String ORDERS_ORIGIN = "http://127.0.0.1:57476";
    private static final String INVOICES_ORIGIN = "http://127.0.0.1:57477";

    // FAIL_ON_TRAILING_TOKENS rejects bodies with extra content after the first
    // JSON value (e.g. `{"messageType":"order"} {}`), which is invalid JSON.
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    // Shared client; the JDK HttpClient is thread-safe.
    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .version(HttpClient.Version.HTTP_1_1)
            .build();

    // Hop-by-hop headers that must never be forwarded end-to-end. Lowercased.
    private static final Set<String> HOP_BY_HOP = Set.of(
            "connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade"
    );

    // Request headers the JDK HttpClient forbids callers from setting. Lowercased.
    // We drop them (rather than fail) since a proxy should let the client set them.
    private static final Set<String> RESTRICTED_REQUEST_HEADERS = Set.of(
            "content-length",
            "host",
            "connection",
            "expect",
            "upgrade"
    );

    public static void main(String[] args) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(LISTEN_PORT), 0);
        server.createContext("/health", App::handleHealth);
        server.createContext("/messages", App::handleMessages);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        System.out.println("Content-Based Router listening on port " + LISTEN_PORT);
    }

    private static void handleHealth(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendPlain(exchange, 405, "Method Not Allowed");
                return;
            }
            sendPlain(exchange, 200, "OK");
        } finally {
            exchange.close();
        }
    }

    private static void handleMessages(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendPlain(exchange, 405, "Method Not Allowed");
                return;
            }

            byte[] body = exchange.getRequestBody().readAllBytes();

            String origin = resolveOrigin(body);
            if (origin == null) {
                // Invalid JSON or schema violation: reject without contacting a backend.
                sendPlain(exchange, 400, "Bad Request");
                return;
            }

            forward(exchange, origin, body);
        } catch (Exception e) {
            // Any unexpected failure talking to the backend.
            try {
                sendPlain(exchange, 502, "Bad Gateway");
            } catch (IOException ignored) {
                // nothing more we can do
            }
        } finally {
            exchange.close();
        }
    }

    /**
     * Validates the body against the input schema and returns the target origin,
     * or null if the request is invalid.
     */
    private static String resolveOrigin(byte[] body) {
        final JsonNode root;
        try {
            // readValue (unlike readTree) honors FAIL_ON_TRAILING_TOKENS, so any
            // content after the first JSON value is treated as invalid JSON.
            root = MAPPER.readValue(body, JsonNode.class);
        } catch (Exception e) {
            return null; // invalid JSON
        }
        if (root == null || !root.isObject()) {
            return null; // must be an object
        }
        JsonNode messageType = root.get("messageType");
        if (messageType == null || !messageType.isTextual()) {
            return null; // required string field missing
        }
        return switch (messageType.asText()) {
            case "order" -> ORDERS_ORIGIN;
            case "invoice" -> INVOICES_ORIGIN;
            default -> null; // not in enum
        };
    }

    private static void forward(HttpExchange exchange, String origin, byte[] body)
            throws IOException, InterruptedException {

        URI incoming = exchange.getRequestURI();
        StringBuilder target = new StringBuilder(origin);
        target.append(incoming.getRawPath());
        if (incoming.getRawQuery() != null) {
            target.append('?').append(incoming.getRawQuery());
        }

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(target.toString()))
                .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));

        Set<String> connectionTokens = connectionTokens(exchange.getRequestHeaders());
        for (Map.Entry<String, List<String>> entry : exchange.getRequestHeaders().entrySet()) {
            String name = entry.getKey();
            String lower = name.toLowerCase(Locale.ROOT);
            if (HOP_BY_HOP.contains(lower)
                    || RESTRICTED_REQUEST_HEADERS.contains(lower)
                    || connectionTokens.contains(lower)) {
                continue;
            }
            for (String value : entry.getValue()) {
                try {
                    builder.header(name, value);
                } catch (IllegalArgumentException ignored) {
                    // Header disallowed by the client; skip it.
                }
            }
        }

        HttpResponse<byte[]> response =
                CLIENT.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());

        Headers responseHeaders = exchange.getResponseHeaders();
        Set<String> respConnectionTokens = connectionTokens(response.headers().map());
        for (Map.Entry<String, List<String>> entry : response.headers().map().entrySet()) {
            String name = entry.getKey();
            String lower = name.toLowerCase(Locale.ROOT);
            if (lower.startsWith(":")) {
                continue; // pseudo-headers
            }
            if (HOP_BY_HOP.contains(lower)
                    || respConnectionTokens.contains(lower)
                    || lower.equals("content-length")) {
                // Content-Length is recomputed by the server based on the body we send.
                continue;
            }
            for (String value : entry.getValue()) {
                responseHeaders.add(name, value);
            }
        }

        byte[] respBody = response.body() == null ? new byte[0] : response.body();
        int status = response.statusCode();
        if (respBody.length == 0) {
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.sendResponseHeaders(status, respBody.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(respBody);
            }
        }
    }

    /** Collects header names listed in any Connection header, lowercased. */
    private static Set<String> connectionTokens(Map<String, List<String>> headers) {
        java.util.HashSet<String> tokens = new java.util.HashSet<>();
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            if (!"connection".equalsIgnoreCase(entry.getKey())) {
                continue;
            }
            for (String value : entry.getValue()) {
                for (String token : value.split(",")) {
                    String t = token.trim().toLowerCase(Locale.ROOT);
                    if (!t.isEmpty()) {
                        tokens.add(t);
                    }
                }
            }
        }
        return tokens;
    }

    private static void sendPlain(HttpExchange exchange, int status, String message) throws IOException {
        byte[] bytes = message.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }
}
