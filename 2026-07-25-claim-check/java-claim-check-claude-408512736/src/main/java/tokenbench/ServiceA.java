package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

/**
 * Service A: the claim producer.
 *
 * Accepts a user message, stashes the {@code userId} in Redis under an opaque
 * claim key with a 5 minute TTL, swaps the {@code userId} for the generated
 * {@code messageId}, and forwards the trimmed message to the intermediary.
 */
final class ServiceA {

    static final String DEFAULT_INTERMEDIARY_URL = "http://127.0.0.1:53747/claimed-messages";
    private static final int CLAIM_TTL_SECONDS = 300;
    private static final List<String> ADDRESS_FIELDS =
            List.of("street", "city", "state", "postalCode", "country");

    private final int port;
    private final JedisPool pool;
    private final String intermediaryUrl;
    private HttpServer server;

    ServiceA(int port, JedisPool pool) {
        this(port, pool, DEFAULT_INTERMEDIARY_URL);
    }

    ServiceA(int port, JedisPool pool, String intermediaryUrl) {
        this.port = port;
        this.pool = pool;
        this.intermediaryUrl = intermediaryUrl;
    }

    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        server.createContext("/health", this::handleHealth);
        server.createContext("/messages", this::handleMessages);
        server.setExecutor(Executors.newFixedThreadPool(16));
        server.start();
    }

    void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    int boundPort() {
        return server.getAddress().getPort();
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            Support.sendStatus(exchange, 405, "method not allowed");
            return;
        }
        Support.send(exchange, 200, "OK".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                "text/plain; charset=utf-8");
    }

    private void handleMessages(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                Support.sendStatus(exchange, 405, "method not allowed");
                return;
            }

            byte[] body = Support.readBody(exchange);
            var parsed = Support.parseObject(body);
            if (parsed.isEmpty()) {
                Support.sendBadRequest(exchange, "invalid JSON object");
                return;
            }
            ObjectNode obj = (ObjectNode) parsed.get();

            if (!isValid(obj)) {
                Support.sendBadRequest(exchange, "invalid or malformed message");
                return;
            }

            String userId = obj.get("userId").asText();
            String messageId = generateMessageId(userId);

            // Store the claim BEFORE forwarding so the value is retrievable by B.
            try (Jedis jedis = pool.getResource()) {
                jedis.setex("claim:" + messageId, CLAIM_TTL_SECONDS, userId);
            }

            // Swap userId -> messageId, preserving every other field.
            obj.remove("userId");
            obj.put("messageId", messageId);
            byte[] forwarded = Support.MAPPER.writeValueAsBytes(obj);

            try {
                Support.DownstreamResult result = Support.postJson(intermediaryUrl, forwarded);
                Support.relay(exchange, result);
            } catch (Support.UnreachableException e) {
                Support.sendStatus(exchange, 502, "intermediary unreachable");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            Support.sendStatus(exchange, 500, "interrupted");
        } catch (Exception e) {
            Support.sendStatus(exchange, 500, "internal error");
        }
    }

    private static boolean isValid(ObjectNode obj) {
        // Must not already carry fields owned by the claim-check flow.
        if (obj.has("messageId") || obj.has("deliveryAddress")) {
            return false;
        }
        if (!Support.isNonEmptyString(obj, "userId") || !Support.isNonEmptyString(obj, "userName")) {
            return false;
        }
        JsonNode address = obj.get("userAddress");
        if (address == null || !address.isObject()) {
            return false;
        }
        for (String field : ADDRESS_FIELDS) {
            if (!Support.isNonEmptyString(address, field)) {
                return false;
            }
        }
        return true;
    }

    /** Opaque, unique id that is not derived from and never equals the user id. */
    private static String generateMessageId(String userId) {
        String candidate;
        do {
            candidate = "message-" + UUID.randomUUID();
        } while (candidate.equals(userId));
        return candidate;
    }
}
