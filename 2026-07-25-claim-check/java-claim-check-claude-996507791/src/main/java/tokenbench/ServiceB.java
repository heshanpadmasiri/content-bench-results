package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.Executors;

/**
 * Service B — the claim consumer.
 *
 * <p>Receives a claimed message, restores the original {@code userId} from Redis, and forwards the
 * rehydrated message to the final delivery endpoint. The claim is deleted only after a successful
 * delivery so failed deliveries can be retried.
 */
final class ServiceB {

    private final Redis redis;

    ServiceB(Redis redis) {
        this.redis = redis;
    }

    HttpServer start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(Config.SERVICE_B_PORT), 0);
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

        // A payload that already carries a userId is malformed for this stage.
        if (obj.has("userId")) {
            Http.sendEmpty(exchange, 400);
            return;
        }

        if (!Json.isNonEmptyString(obj.get("messageId"))) {
            Http.sendEmpty(exchange, 400);
            return;
        }

        String messageId = obj.get("messageId").asText();
        String claimKey = Config.CLAIM_KEY_PREFIX + messageId;

        String userId = redis.readClaim(claimKey);
        if (userId == null) {
            // Unknown or expired claim — do not contact the final endpoint.
            Http.sendEmpty(exchange, 404);
            return;
        }

        // Rehydrate: drop the messageId and restore the userId, preserving everything else.
        obj.remove("messageId");
        obj.put("userId", userId);

        byte[] forwardBody = Json.MAPPER.writeValueAsBytes(obj);
        Downstream.Result result = Downstream.postJson(Config.FINAL_URL, forwardBody);

        // Delete the claim only after a confirmed successful delivery; otherwise keep it for retry.
        if (result.reachable() && result.is2xx()) {
            redis.deleteClaim(claimKey);
        }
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
