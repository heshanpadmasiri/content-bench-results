package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.UUID;
import java.util.concurrent.Executors;

/**
 * Service A — the claim producer.
 *
 * <p>Accepts a user message, stores only the {@code userId} in Redis under an opaque message id,
 * strips the {@code userId} from the payload, and forwards the claimed message to the intermediary.
 */
final class ServiceA {

    private static final String[] REQUIRED_ADDRESS_FIELDS =
            {"street", "city", "state", "postalCode", "country"};

    private final Redis redis;

    ServiceA(Redis redis) {
        this.redis = redis;
    }

    HttpServer start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(Config.SERVICE_A_PORT), 0);
        server.createContext("/health", this::handleHealth);
        server.createContext("/messages", this::handleMessages);
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        return server;
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                Http.sendEmpty(exchange, 405);
                return;
            }
            Http.sendText(exchange, 200, "ok");
        } finally {
            exchange.close();
        }
    }

    private void handleMessages(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                Http.sendEmpty(exchange, 405);
                return;
            }
            process(exchange);
        } catch (Exception e) {
            // Any unexpected failure is surfaced as a server error rather than a hang.
            safeError(exchange);
        } finally {
            exchange.close();
        }
    }

    private void process(HttpExchange exchange) throws IOException {
        byte[] rawBody = Http.readBody(exchange);

        JsonNode node;
        try {
            node = Json.parseStrict(rawBody);
        } catch (IOException parseError) {
            Http.sendEmpty(exchange, 400);
            return;
        }

        if (!node.isObject()) {
            Http.sendEmpty(exchange, 400);
            return;
        }
        ObjectNode obj = (ObjectNode) node;

        // Reject payloads that already carry the fields this stage is supposed to produce.
        if (obj.has("messageId") || obj.has("deliveryAddress")) {
            Http.sendEmpty(exchange, 400);
            return;
        }

        if (!Json.isNonEmptyString(obj.get("userId")) || !Json.isNonEmptyString(obj.get("userName"))) {
            Http.sendEmpty(exchange, 400);
            return;
        }

        JsonNode address = obj.get("userAddress");
        if (address == null || !address.isObject()) {
            Http.sendEmpty(exchange, 400);
            return;
        }
        for (String field : REQUIRED_ADDRESS_FIELDS) {
            if (!Json.isNonEmptyString(address.get(field))) {
                Http.sendEmpty(exchange, 400);
                return;
            }
        }

        // Input is valid — mint an opaque message id that is not derived from the user id.
        String userId = obj.get("userId").asText();
        String messageId = "msg-" + UUID.randomUUID().toString().replace("-", "");
        String claimKey = Config.CLAIM_KEY_PREFIX + messageId;

        // Store only the userId, then reshape the payload before forwarding.
        redis.storeClaim(claimKey, userId, Config.CLAIM_TTL_SECONDS);

        obj.remove("userId");
        obj.put("messageId", messageId);

        byte[] forwardBody = Json.MAPPER.writeValueAsBytes(obj);
        Downstream.Result result = Downstream.postJson(Config.INTERMEDIARY_URL, forwardBody);
        Http.relay(exchange, result);
    }

    private void safeError(HttpExchange exchange) {
        try {
            Http.sendEmpty(exchange, 500);
        } catch (IOException ignored) {
            // Nothing further we can do.
        }
    }
}
