package tokenbench;

import com.fasterxml.jackson.core.JsonParser;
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
 * Content Enricher HTTP server.
 *
 * Exposes:
 *   GET  /health   -> 200 when ready
 *   POST /messages -> enriches an incoming JSON message with the user's
 *                     postal address (looked up in PostgreSQL) and forwards
 *                     the enriched message to a downstream endpoint.
 */
public class App {

    static final int PORT = 60378;

    static final String DB_URL =
            "jdbc:postgresql://127.0.0.1:60379/tokenbench";
    static final String DB_USER = "tokenbench";
    static final String DB_PASSWORD = "tokenbench";

    static final String DOWNSTREAM_URL =
            "http://127.0.0.1:60380/enriched-messages";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public static void main(String[] args) throws Exception {
        // Ensure the PostgreSQL driver is registered.
        Class.forName("org.postgresql.Driver");

        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 0);
        server.createContext("/health", App::handleHealth);
        server.createContext("/messages", App::handleMessages);
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        System.out.println("Content Enricher listening on port " + PORT);
    }

    // --- Handlers ---------------------------------------------------------

    private static void handleHealth(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendEmpty(exchange, 405);
                return;
            }
            sendText(exchange, 200, "OK");
        } finally {
            exchange.close();
        }
    }

    private static void handleMessages(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendEmpty(exchange, 405);
                return;
            }

            byte[] rawBody;
            try (InputStream in = exchange.getRequestBody()) {
                rawBody = in.readAllBytes();
            }

            // Parse JSON. Malformed -> 400. Reject trailing content after the
            // first JSON value (e.g. "{...} {}") as malformed.
            JsonNode root;
            try (JsonParser parser = MAPPER.getFactory().createParser(rawBody)) {
                root = MAPPER.readTree(parser);
                if (root == null || parser.nextToken() != null) {
                    sendEmpty(exchange, 400);
                    return;
                }
            } catch (Exception e) {
                sendEmpty(exchange, 400);
                return;
            }

            // Must be a JSON object.
            if (root == null || !root.isObject()) {
                sendEmpty(exchange, 400);
                return;
            }
            ObjectNode message = (ObjectNode) root;

            // Validate user.id: user must be an object with a non-empty string id.
            JsonNode userNode = message.get("user");
            if (userNode == null || !userNode.isObject()) {
                sendEmpty(exchange, 400);
                return;
            }
            JsonNode idNode = userNode.get("id");
            if (idNode == null || !idNode.isTextual() || idNode.asText().isEmpty()) {
                sendEmpty(exchange, 400);
                return;
            }
            String userId = idNode.asText();

            // Reject if an address already exists at top level or under user.
            if (message.has("address") || userNode.has("address")) {
                sendEmpty(exchange, 400);
                return;
            }

            // Database lookup.
            AddressLookup lookup;
            try {
                lookup = lookupAddress(userId);
            } catch (Exception e) {
                // Database lookup failed.
                sendEmpty(exchange, 503);
                return;
            }
            if (!lookup.found) {
                sendEmpty(exchange, 404);
                return;
            }

            // Enrich: add top-level "address" while preserving all original fields.
            message.set("address", lookup.address);

            byte[] enriched = MAPPER.writeValueAsBytes(message);

            // Forward to downstream.
            HttpResponse<byte[]> downstream;
            try {
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(DOWNSTREAM_URL))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(enriched))
                        .build();
                downstream = HTTP_CLIENT.send(req, HttpResponse.BodyHandlers.ofByteArray());
            } catch (Exception e) {
                // Downstream unreachable.
                sendEmpty(exchange, 502);
                return;
            }

            int status = downstream.statusCode();
            if (status >= 200 && status < 300) {
                sendEmpty(exchange, 202);
            } else {
                // Relay downstream status and body.
                byte[] body = downstream.body();
                String contentType = downstream.headers()
                        .firstValue("Content-Type")
                        .orElse("application/octet-stream");
                exchange.getResponseHeaders().set("Content-Type", contentType);
                exchange.sendResponseHeaders(status, body == null ? 0 : body.length);
                if (body != null && body.length > 0) {
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(body);
                    }
                }
            }
        } catch (Exception e) {
            // Unexpected failure; avoid leaking a hung connection.
            try {
                sendEmpty(exchange, 500);
            } catch (IOException ignored) {
                // nothing more we can do
            }
        } finally {
            exchange.close();
        }
    }

    // --- Database ---------------------------------------------------------

    private static AddressLookup lookupAddress(String userId) throws Exception {
        String sql = "SELECT street, city, state, postal_code, country "
                + "FROM user_addresses WHERE user_id = ?";
        try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, userId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return AddressLookup.notFound();
                }
                ObjectNode address = MAPPER.createObjectNode();
                address.put("street", rs.getString("street"));
                address.put("city", rs.getString("city"));
                address.put("state", rs.getString("state"));
                address.put("postalCode", rs.getString("postal_code"));
                address.put("country", rs.getString("country"));
                return AddressLookup.of(address);
            }
        }
    }

    private static final class AddressLookup {
        final boolean found;
        final ObjectNode address;

        private AddressLookup(boolean found, ObjectNode address) {
            this.found = found;
            this.address = address;
        }

        static AddressLookup notFound() {
            return new AddressLookup(false, null);
        }

        static AddressLookup of(ObjectNode address) {
            return new AddressLookup(true, address);
        }
    }

    // --- Response helpers -------------------------------------------------

    private static void sendEmpty(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
    }

    private static void sendText(HttpExchange exchange, int status, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
