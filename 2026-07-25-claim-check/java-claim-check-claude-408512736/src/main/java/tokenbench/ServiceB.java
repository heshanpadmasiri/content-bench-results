package tokenbench;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.Executors;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

/**
 * Service B: the claim redeemer.
 *
 * Receives a claimed message, looks up the stashed {@code userId} in Redis by
 * {@code messageId}, restores it, and forwards the rehydrated message to the
 * final delivery endpoint. The claim is deleted only once delivery succeeds.
 */
final class ServiceB {

    static final String DEFAULT_FINAL_URL = "http://127.0.0.1:53748/deliveries";

    private final int port;
    private final JedisPool pool;
    private final String finalUrl;
    private HttpServer server;

    ServiceB(int port, JedisPool pool) {
        this(port, pool, DEFAULT_FINAL_URL);
    }

    ServiceB(int port, JedisPool pool, String finalUrl) {
        this.port = port;
        this.pool = pool;
        this.finalUrl = finalUrl;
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

            // A redeemed message must not carry a userId, and must carry a messageId.
            if (obj.has("userId") || !Support.isNonEmptyString(obj, "messageId")) {
                Support.sendBadRequest(exchange, "invalid or malformed message");
                return;
            }

            String messageId = obj.get("messageId").asText();
            String claimKey = "claim:" + messageId;

            String userId;
            try (Jedis jedis = pool.getResource()) {
                userId = jedis.get(claimKey);
            }
            if (userId == null) {
                Support.sendStatus(exchange, 404, "claim not found");
                return;
            }

            // Restore userId in place of messageId, preserving every other field.
            obj.remove("messageId");
            obj.put("userId", userId);
            byte[] forwarded = Support.MAPPER.writeValueAsBytes(obj);

            try {
                Support.DownstreamResult result = Support.postJson(finalUrl, forwarded);
                if (result.status() >= 200 && result.status() < 300) {
                    // Delete the claim only after a confirmed successful delivery.
                    try (Jedis jedis = pool.getResource()) {
                        jedis.del(claimKey);
                    }
                    Support.sendAccepted(exchange);
                } else {
                    // Retain the claim so the message can be retried later.
                    Support.send(exchange, result.status(), result.body(), result.contentType());
                }
            } catch (Support.UnreachableException e) {
                // Retain the claim; delivery endpoint is unreachable.
                Support.sendStatus(exchange, 502, "delivery endpoint unreachable");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            Support.sendStatus(exchange, 500, "interrupted");
        } catch (Exception e) {
            Support.sendStatus(exchange, 500, "internal error");
        }
    }
}
