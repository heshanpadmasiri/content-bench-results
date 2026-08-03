package tokenbench;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;

/** Exposes {@code GET /health} and {@code POST /orders} on the fixed HTTP port. */
public final class HttpApi implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(HttpApi.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final OrderProducer producer;
    private final Readiness readiness;
    private HttpServer server;

    public HttpApi(OrderProducer producer, Readiness readiness) {
        this.producer = producer;
        this.readiness = readiness;
    }

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("0.0.0.0", Config.HTTP_PORT), 0);
        server.createContext("/health", new HealthHandler());
        server.createContext("/orders", new OrdersHandler());
        server.setExecutor(Executors.newFixedThreadPool(16));
        server.start();
        LOG.info("HTTP server listening on port {}", Config.HTTP_PORT);
    }

    private final class HealthHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                    sendJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                    return;
                }
                if (readiness.isReady()) {
                    sendJson(exchange, 200, "{\"status\":\"ok\"}");
                } else {
                    sendJson(exchange, 503, "{\"status\":\"not_ready\"}");
                }
            } finally {
                exchange.close();
            }
        }
    }

    private final class OrdersHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                    sendJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                    return;
                }

                byte[] body = readBody(exchange);
                EventValidator.Result result = EventValidator.validate(body);
                if (!result.valid) {
                    sendJson(exchange, 400, errorJson(result.error));
                    return;
                }

                try {
                    producer.publishSync(result.route.topic, result.eventId, body);
                } catch (Exception e) {
                    LOG.warn("Kafka publish failed for event {}: {}", result.eventId, e.getMessage());
                    sendJson(exchange, 503, errorJson("kafka unavailable"));
                    return;
                }

                ObjectNode ok = MAPPER.createObjectNode();
                ok.put("status", "accepted");
                ok.put("eventId", result.eventId);
                sendJson(exchange, 202, MAPPER.writeValueAsString(ok));
            } catch (Exception e) {
                LOG.error("error handling POST /orders", e);
                try {
                    sendJson(exchange, 500, errorJson("internal error"));
                } catch (IOException ignore) {
                    // response may already be committed
                }
            } finally {
                exchange.close();
            }
        }
    }

    private static byte[] readBody(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            return in.readAllBytes();
        }
    }

    private static String errorJson(String message) {
        try {
            ObjectNode n = MAPPER.createObjectNode();
            n.put("error", message == null ? "invalid request" : message);
            return MAPPER.writeValueAsString(n);
        } catch (Exception e) {
            return "{\"error\":\"invalid request\"}";
        }
    }

    private static void sendJson(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    @Override
    public void close() {
        if (server != null) {
            server.stop(0);
        }
    }
}
