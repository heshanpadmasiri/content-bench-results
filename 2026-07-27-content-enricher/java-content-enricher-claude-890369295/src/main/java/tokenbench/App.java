package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.concurrent.Executors;

/**
 * Content Enricher HTTP service.
 *
 * <p>Exposes {@code GET /health} and {@code POST /messages} on a fixed port. The
 * {@code POST /messages} endpoint enriches an incoming JSON message with the user's postal
 * address (looked up in PostgreSQL by {@code user.id}) and forwards the enriched message to a
 * downstream endpoint.
 */
public final class App {

    // ---- Fixed configuration -------------------------------------------------------------
    private static final int HTTP_PORT = 60241;

    private static final String DB_URL = "jdbc:postgresql://127.0.0.1:60242/tokenbench";
    private static final String DB_USER = "tokenbench";
    private static final String DB_PASSWORD = "tokenbench";

    private static final String DOWNSTREAM_URL = "http://127.0.0.1:60243/enriched-messages";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    private App() {
    }

    public static void main(String[] args) throws Exception {
        // Ensure the PostgreSQL driver is registered.
        Class.forName("org.postgresql.Driver");

        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", HTTP_PORT), 0);
        server.createContext("/health", App::handleHealth);
        server.createContext("/messages", App::handleMessages);
        server.setExecutor(Executors.newFixedThreadPool(32));
        server.start();

        System.out.println("token-bench-target listening on port " + HTTP_PORT);

        // Keep the JVM alive; the benchmark manages start/stop.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(0)));
    }

    // ---- /health -------------------------------------------------------------------------

    private static void handleHealth(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendEmpty(exchange, 405);
                return;
            }
            sendJson(exchange, 200, "{\"status\":\"ok\"}");
        } finally {
            exchange.close();
        }
    }

    // ---- /messages -----------------------------------------------------------------------

    private static void handleMessages(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendEmpty(exchange, 405);
                return;
            }

            byte[] rawBody = readAll(exchange.getRequestBody());

            // 1. Parse and validate the incoming message. The parse is strict: any content
            //    after the first JSON value (trailing tokens) makes the request malformed.
            JsonNode root;
            try {
                root = parseStrict(rawBody);
            } catch (IOException parseError) {
                sendError(exchange, 400, "malformed JSON");
                return;
            }

            String validationError = validate(root);
            if (validationError != null) {
                sendError(exchange, 400, validationError);
                return;
            }

            ObjectNode message = (ObjectNode) root;
            String userId = message.get("user").get("id").asText();

            // 2. Look up the address in PostgreSQL.
            ObjectNode address;
            try {
                address = lookupAddress(userId);
            } catch (Exception dbError) {
                sendError(exchange, 503, "database unavailable");
                return;
            }
            if (address == null) {
                sendError(exchange, 404, "address not found");
                return;
            }

            // 3. Enrich the message with the address (preserving all original fields).
            message.set("address", address);
            byte[] enriched = MAPPER.writeValueAsBytes(message);

            // 4. Forward the enriched message downstream and relay the outcome.
            forwardDownstream(exchange, enriched);
        } finally {
            exchange.close();
        }
    }

    /**
     * Parses exactly one JSON value from the body. Throws {@link IOException} if the body is not
     * valid JSON or if any non-whitespace content follows the first value (trailing tokens).
     */
    private static JsonNode parseStrict(byte[] body) throws IOException {
        try (com.fasterxml.jackson.core.JsonParser parser = MAPPER.getFactory().createParser(body)) {
            JsonNode node = MAPPER.readTree(parser);
            if (node == null) {
                throw new IOException("empty body");
            }
            if (parser.nextToken() != null) {
                throw new IOException("trailing content after JSON value");
            }
            return node;
        }
    }

    /**
     * Validates the incoming message. Returns {@code null} when valid, otherwise a short
     * description of the problem (the request must be rejected with HTTP 400).
     */
    private static String validate(JsonNode root) {
        if (root == null || !root.isObject()) {
            return "request body must be a JSON object";
        }
        // Must not already contain a top-level address field.
        if (root.has("address")) {
            return "top-level 'address' field is not allowed";
        }

        JsonNode user = root.get("user");
        if (user == null || !user.isObject()) {
            return "missing or invalid 'user' object";
        }
        // Must not already contain a nested user.address field.
        if (user.has("address")) {
            return "nested 'user.address' field is not allowed";
        }

        JsonNode id = user.get("id");
        if (id == null || !id.isTextual() || id.asText().isEmpty()) {
            return "missing or invalid 'user.id'";
        }
        return null;
    }

    /**
     * Looks up the user's address. Returns an {@link ObjectNode} with the address fields, or
     * {@code null} when no row exists. Throws on any database failure.
     */
    private static ObjectNode lookupAddress(String userId) throws Exception {
        String sql = "SELECT street, city, state, postal_code, country "
                + "FROM user_addresses WHERE user_id = ?";
        try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, userId);
            try (ResultSet rs = stmt.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                ObjectNode address = MAPPER.createObjectNode();
                address.put("street", rs.getString("street"));
                address.put("city", rs.getString("city"));
                address.put("state", rs.getString("state"));
                address.put("postalCode", rs.getString("postal_code"));
                address.put("country", rs.getString("country"));
                return address;
            }
        }
    }

    /**
     * POSTs the enriched body to the downstream endpoint and relays the result to the client.
     */
    private static void forwardDownstream(HttpExchange exchange, byte[] enriched) throws IOException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(DOWNSTREAM_URL))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(enriched))
                .build();

        HttpResponse<byte[]> response;
        try {
            response = HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofByteArray());
        } catch (IOException | InterruptedException unreachable) {
            if (unreachable instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            // Downstream could not be reached.
            sendError(exchange, 502, "downstream unreachable");
            return;
        }

        int status = response.statusCode();
        if (status >= 200 && status < 300) {
            // Success: report accepted with an empty body.
            sendEmpty(exchange, 202);
            return;
        }

        // Relay 4xx/5xx status and body verbatim.
        byte[] body = response.body() == null ? new byte[0] : response.body();
        String contentType = response.headers().firstValue("Content-Type").orElse("application/json");
        exchange.getResponseHeaders().set("Content-Type", contentType);
        writeResponse(exchange, status, body);
    }

    // ---- HTTP helpers --------------------------------------------------------------------

    private static byte[] readAll(InputStream in) throws IOException {
        try (in) {
            return in.readAllBytes();
        }
    }

    private static void sendJson(HttpExchange exchange, int status, String json) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        writeResponse(exchange, status, json.getBytes(StandardCharsets.UTF_8));
    }

    private static void sendError(HttpExchange exchange, int status, String message) throws IOException {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("error", message);
        sendJson(exchange, status, node.toString());
    }

    private static void sendEmpty(HttpExchange exchange, int status) throws IOException {
        writeResponse(exchange, status, new byte[0]);
    }

    private static void writeResponse(HttpExchange exchange, int status, byte[] body) throws IOException {
        if (body.length == 0) {
            // -1 => no response body.
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        }
    }
}
