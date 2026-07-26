package tokenbench;

import java.io.IOException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import redis.clients.jedis.JedisPool;
import redis.clients.jedis.Jedis;

/**
 * Service B — the claim consumer.
 *
 * Looks up a claim by {@code messageId}, restores the original {@code userId}
 * from Redis, forwards the rehydrated message to the final endpoint, and only
 * deletes the claim once the final endpoint confirms delivery with a 2xx.
 */
public final class ServiceB implements HttpHandler {

    private final ObjectMapper mapper;
    private final JedisPool redis;
    private final Forwarder forwarder;

    public ServiceB(ObjectMapper mapper, JedisPool redis, Forwarder forwarder) {
        this.mapper = mapper;
        this.redis = redis;
        this.forwarder = forwarder;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                Http.sendEmpty(exchange, 405);
                return;
            }

            byte[] raw = Http.readBody(exchange);

            ObjectNode message = parseAndValidate(raw);
            if (message == null) {
                Http.sendEmpty(exchange, 400);
                return;
            }

            String messageId = message.get("messageId").asText();
            String key = Config.CLAIM_KEY_PREFIX + messageId;

            String userId;
            try (Jedis jedis = redis.getResource()) {
                userId = jedis.get(key);
            }
            if (userId == null) {
                // No such claim (never existed or already consumed / expired).
                Http.sendEmpty(exchange, 404);
                return;
            }

            // Drop messageId, restore userId, keep everything else intact.
            message.remove("messageId");
            message.put("userId", userId);

            byte[] outbound = mapper.writeValueAsBytes(message);
            Forwarder.Result result = forwarder.post(Config.FINAL_URL, outbound);

            if (!result.reachable) {
                // Final endpoint unreachable: keep the claim for retry.
                Http.sendEmpty(exchange, 502);
                return;
            }
            if (result.is2xx()) {
                // Delete the claim only after a confirmed 2xx delivery, and delete
                // it BEFORE responding so a caller observing 202 never sees a stale
                // claim.
                try (Jedis jedis = redis.getResource()) {
                    jedis.del(key);
                }
                Http.sendEmpty(exchange, 202);
                return;
            }
            // Downstream rejected (4xx/5xx): relay exactly and keep the claim so the
            // message can be retried.
            Http.send(exchange, result.status, result.body, result.contentType);
        } catch (Exception e) {
            safe500(exchange);
        }
    }

    /**
     * Parse and validate the request body. Returns the mutable message node when
     * valid, or {@code null} when the input is malformed, already carries a
     * top-level {@code userId}, or lacks a non-empty {@code messageId}.
     */
    private ObjectNode parseAndValidate(byte[] raw) {
        JsonNode root;
        try {
            root = mapper.readValue(raw, JsonNode.class);
        } catch (IOException e) {
            return null;
        }
        if (root == null || !root.isObject()) {
            return null;
        }
        ObjectNode obj = (ObjectNode) root;
        if (obj.has("userId")) {
            return null;
        }
        if (!isNonEmptyString(obj.get("messageId"))) {
            return null;
        }
        return obj;
    }

    private static boolean isNonEmptyString(JsonNode node) {
        return node != null && node.isTextual() && !node.asText().isEmpty();
    }

    private static void safe500(HttpExchange exchange) {
        try {
            Http.sendEmpty(exchange, 500);
        } catch (IOException ignored) {
            // nothing more we can do
        }
    }
}
