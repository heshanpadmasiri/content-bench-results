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
 * Content Enricher HTTP server.
 *
 * Exposes:
 *   GET  /health   -> 200 when ready
 *   POST /messages -> enriches an incoming message with an address looked up from PostgreSQL
 *                     and forwards the enriched JSON to a downstream endpoint.
 */
public class App {

    static final int PORT = 60537;

    static final String DB_URL = "jdbc:postgresql://127.0.0.1:60538/tokenbench";
    static final String DB_USER = "tokenbench";
    static final String DB_PASSWORD = "tokenbench";

    static final String DOWNSTREAM_URL = "http://127.0.0.1:60539/enriched-messages";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public static void main(String[] args) throws Exception {
        // Ensure the PostgreSQL JDBC driver is registered.
        try {
            Class.forName("org.postgresql.Driver");
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("PostgreSQL JDBC driver not found", e);
        }

        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 0);
        server.createContext("/health", App::handleHealth);
        server.createContext("/messages", App::handleMessages);
        server.setExecutor(Executors.newFixedThreadPool(16));
        server.start();
        System.out.println("Content Enricher listening on port " + PORT);
    }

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
            try (InputStream is = exchange.getRequestBody()) {
                rawBody = is.readAllBytes();
            }

            // Parse JSON; reject malformed input and any trailing content after the
            // first JSON value (e.g. `{...} {}`).
            JsonNode root;
            try (com.fasterxml.jackson.core.JsonParser parser =
                         MAPPER.getFactory().createParser(rawBody)) {
                root = MAPPER.readTree(parser);
                if (parser.nextToken() != null) {
                    sendEmpty(exchange, 400);
                    return;
                }
            } catch (Exception e) {
                sendEmpty(exchange, 400);
                return;
            }

            // Must be a JSON object.
            if (root == null || root.isMissingNode() || !root.isObject()) {
                sendEmpty(exchange, 400);
                return;
            }

            // Validate user.id.
            JsonNode userNode = root.get("user");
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

            // Reject requests that already carry an address (top-level or nested under user).
            if (root.has("address") || userNode.has("address")) {
                sendEmpty(exchange, 400);
                return;
            }

            // Look up the address.
            AddressRow address;
            try {
                address = lookupAddress(userId);
            } catch (Exception e) {
                // Database lookup failed.
                sendEmpty(exchange, 503);
                return;
            }

            if (address == null) {
                // No matching row.
                sendEmpty(exchange, 404);
                return;
            }

            // Enrich: add a top-level "address" field, preserving all original fields/order.
            ObjectNode enriched = (ObjectNode) root;
            ObjectNode addressNode = MAPPER.createObjectNode();
            addressNode.put("street", address.street);
            addressNode.put("city", address.city);
            addressNode.put("state", address.state);
            addressNode.put("postalCode", address.postalCode);
            addressNode.put("country", address.country);
            enriched.set("address", addressNode);

            byte[] enrichedBytes = MAPPER.writeValueAsBytes(enriched);

            // Forward downstream.
            forwardDownstream(exchange, enrichedBytes);
        } catch (Exception e) {
            // Any unexpected error -> generic server error.
            try {
                sendEmpty(exchange, 500);
            } catch (IOException ignored) {
                // nothing more we can do
            }
        } finally {
            exchange.close();
        }
    }

    private static void forwardDownstream(HttpExchange exchange, byte[] body) throws IOException {
        HttpResponse<byte[]> response;
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(DOWNSTREAM_URL))
                    .timeout(Duration.ofSeconds(30))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build();
            response = HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofByteArray());
        } catch (Exception e) {
            // Downstream could not be reached.
            sendEmpty(exchange, 502);
            return;
        }

        int status = response.statusCode();
        if (status >= 200 && status < 300) {
            // Success: empty 202.
            sendEmpty(exchange, 202);
        } else {
            // Relay the downstream status and body.
            byte[] relayBody = response.body() != null ? response.body() : new byte[0];
            response.headers().firstValue("Content-Type")
                    .ifPresent(ct -> exchange.getResponseHeaders().set("Content-Type", ct));
            sendBytes(exchange, status, relayBody);
        }
    }

    private static AddressRow lookupAddress(String userId) throws Exception {
        String sql = "SELECT street, city, state, postal_code, country "
                + "FROM user_addresses WHERE user_id = ?";
        try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, userId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                AddressRow row = new AddressRow();
                row.street = rs.getString("street");
                row.city = rs.getString("city");
                row.state = rs.getString("state");
                row.postalCode = rs.getString("postal_code");
                row.country = rs.getString("country");
                return row;
            }
        }
    }

    private static void sendEmpty(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
    }

    private static void sendText(HttpExchange exchange, int status, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        sendBytes(exchange, status, bytes);
    }

    private static void sendBytes(HttpExchange exchange, int status, byte[] bytes) throws IOException {
        if (bytes.length == 0) {
            exchange.sendResponseHeaders(status, -1);
            return;
        }
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static final class AddressRow {
        String street;
        String city;
        String state;
        String postalCode;
        String country;
    }
}
