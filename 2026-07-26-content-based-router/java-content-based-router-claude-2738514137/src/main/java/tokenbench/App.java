package tokenbench;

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
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;

/**
 * Content-Based Router.
 *
 * Exposes an HTTP server on port 57160 with:
 *   GET  /health   -> readiness probe (200)
 *   POST /messages -> validates the JSON body against a fixed schema and proxies
 *                     the request to a backend selected by "messageType".
 */
public final class App {

    static final int PORT = 57160;

    static final String ORDERS_BACKEND = "http://127.0.0.1:57161";
    static final String INVOICES_BACKEND = "http://127.0.0.1:57162";

    /**
     * Hop-by-hop headers (RFC 7230 §6.1) plus framing/host headers that must not
     * be relayed in either direction. Compared lower-case.
     */
    private static final Set<String> HOP_BY_HOP = Set.of(
            "connection",
            "keep-alive",
            "proxy-connection",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailer",
            "trailers",
            "transfer-encoding",
            "upgrade",
            "host",
            "content-length"
    );

    private final HttpClient client;

    App() {
        this.client = HttpClient.newBuilder()
                // Pin to HTTP/1.1: the HTTP/2 client attempts an h2c upgrade over
                // cleartext, which injects "Connection: Upgrade, HTTP2-Settings"
                // (a hop-by-hop header) into the request sent to the backend.
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    public static void main(String[] args) throws IOException {
        // Allow forwarding otherwise-restricted end-to-end headers verbatim.
        System.setProperty("jdk.httpclient.allowRestrictedHeaders",
                "host,connection,content-length,transfer-encoding,upgrade,expect,date,from,via,warning");

        App app = new App();
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", PORT), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/health", app::handleHealth);
        server.createContext("/messages", app::handleMessages);

        server.start();
        System.out.println("Content-Based Router listening on port " + PORT);
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                writeText(exchange, 405, "Method Not Allowed");
                return;
            }
            writeText(exchange, 200, "OK");
        } finally {
            exchange.close();
        }
    }

    private void handleMessages(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                writeText(exchange, 405, "Method Not Allowed");
                return;
            }

            byte[] body = readAll(exchange.getRequestBody());

            String backend = selectBackend(body);
            if (backend == null) {
                // Invalid JSON or schema violation: reject without contacting a backend.
                writeText(exchange, 400, "Bad Request");
                return;
            }

            proxy(exchange, backend, body);
        } catch (Exception e) {
            // Any unexpected failure (e.g. backend unreachable) becomes a 502.
            try {
                writeText(exchange, 502, "Bad Gateway");
            } catch (IOException ignored) {
                // response may already be committed
            }
        } finally {
            exchange.close();
        }
    }

    /**
     * Validates {@code body} against the required schema and returns the target
     * backend origin, or {@code null} if the request is invalid.
     */
    static String selectBackend(byte[] body) {
        final Object parsed;
        try {
            parsed = Json.parse(new String(body, StandardCharsets.UTF_8));
        } catch (RuntimeException e) {
            return null; // invalid JSON
        }
        if (!(parsed instanceof Map<?, ?> obj)) {
            return null; // schema: type must be object
        }
        if (!obj.containsKey("messageType")) {
            return null; // schema: messageType is required
        }
        Object messageType = obj.get("messageType");
        if (!(messageType instanceof String type)) {
            return null; // schema: messageType must be a string
        }
        switch (type) {
            case "order":
                return ORDERS_BACKEND;
            case "invoice":
                return INVOICES_BACKEND;
            default:
                return null; // schema: not in enum
        }
    }

    private void proxy(HttpExchange exchange, String backendOrigin, byte[] body) throws Exception {
        URI incoming = exchange.getRequestURI();
        // Append the incoming path (and query) to the backend origin.
        StringBuilder target = new StringBuilder(backendOrigin);
        target.append(incoming.getRawPath());
        if (incoming.getRawQuery() != null) {
            target.append('?').append(incoming.getRawQuery());
        }

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(target.toString()))
                .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));

        // Any header named in the request's Connection header is hop-by-hop too.
        Set<String> requestHopByHop = connectionTokens(exchange.getRequestHeaders().get("Connection"));

        // Forward end-to-end request headers only.
        for (Map.Entry<String, List<String>> header : exchange.getRequestHeaders().entrySet()) {
            String name = header.getKey();
            if (name == null || isHopByHop(name, requestHopByHop)) {
                continue;
            }
            for (String value : header.getValue()) {
                builder.header(name, value);
            }
        }

        HttpResponse<byte[]> response =
                client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());

        // Relay end-to-end response headers only.
        Set<String> responseHopByHop =
                connectionTokens(response.headers().allValues("Connection"));
        Headers out = exchange.getResponseHeaders();
        for (Map.Entry<String, List<String>> header : response.headers().map().entrySet()) {
            String name = header.getKey();
            if (name == null || name.startsWith(":") || isHopByHop(name, responseHopByHop)) {
                continue;
            }
            out.put(name, List.copyOf(header.getValue()));
        }

        byte[] responseBody = response.body() == null ? new byte[0] : response.body();
        long length = responseBody.length == 0 ? -1 : responseBody.length;
        exchange.sendResponseHeaders(response.statusCode(), length);
        if (responseBody.length > 0) {
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(responseBody);
            }
        }
    }

    private static boolean isHopByHop(String name, Set<String> connectionListed) {
        String lower = name.toLowerCase(Locale.ROOT);
        return HOP_BY_HOP.contains(lower) || connectionListed.contains(lower);
    }

    /**
     * Parses the comma-separated header names listed in one or more Connection
     * header values; per RFC 7230 §6.1 those headers are hop-by-hop.
     */
    private static Set<String> connectionTokens(List<String> connectionValues) {
        if (connectionValues == null || connectionValues.isEmpty()) {
            return Set.of();
        }
        Set<String> tokens = new HashSet<>();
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

    private static void writeText(HttpExchange exchange, int status, String message) throws IOException {
        byte[] bytes = message.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        if (bytes.length > 0) {
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        }
    }

    private static byte[] readAll(InputStream in) throws IOException {
        try (in) {
            return in.readAllBytes();
        }
    }
}
