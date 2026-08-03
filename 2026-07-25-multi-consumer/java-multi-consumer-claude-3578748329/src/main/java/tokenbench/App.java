package tokenbench;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.core.io.JsonStringEncoder;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * Asynchronous multi-consumer order fulfillment service.
 *
 * <p>Exposes {@code POST /orders} and {@code GET /health} on port 49414, runs a
 * Kafka producer for ingestion, and starts three concurrent consumers (one per
 * fulfillment route) that persist events into per-route PostgreSQL databases.
 */
public final class App {

    private final Publisher publisher = new Publisher();
    private final List<FulfillmentConsumer> consumers = new ArrayList<>();

    private final AtomicBoolean producerReady = new AtomicBoolean(false);
    private final AtomicBoolean dbReady = new AtomicBoolean(false);

    public static void main(String[] args) throws Exception {
        new App().start();
    }

    private void start() throws IOException {
        for (Route route : Route.values()) {
            consumers.add(new FulfillmentConsumer(route));
        }

        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", Config.HTTP_PORT), 0);
        server.createContext("/health", this::handleHealth);
        server.createContext("/orders", this::handleOrders);
        server.setExecutor(Executors.newFixedThreadPool(16));
        server.start();
        System.out.println("[app] HTTP server listening on port " + Config.HTTP_PORT);

        Thread bringUp = new Thread(this::bringUpInfrastructure, "bring-up");
        bringUp.setDaemon(true);
        bringUp.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> shutdown(server)));
    }

    /**
     * Brings up Kafka and the databases and launches the consumers. Retries
     * until each dependency is reachable so a slow-starting broker or database
     * does not permanently fail readiness.
     */
    private void bringUpInfrastructure() {
        while (!producerReady.get()) {
            try {
                publisher.verifyConnectivity();
                producerReady.set(true);
            } catch (Exception e) {
                System.err.println("[app] waiting for Kafka: " + e);
                sleep(1000);
            }
        }
        System.out.println("[app] Kafka producer ready");

        while (!dbReady.get()) {
            boolean allOk = true;
            for (FulfillmentConsumer consumer : consumers) {
                try {
                    consumer.verifyDb();
                } catch (Exception e) {
                    allOk = false;
                    System.err.println("[app] waiting for database " + consumer.route().fulfillmentType
                            + ": " + e);
                }
            }
            if (allOk) {
                dbReady.set(true);
            } else {
                sleep(1000);
            }
        }
        System.out.println("[app] all databases ready");

        for (FulfillmentConsumer consumer : consumers) {
            Thread t = new Thread(consumer, "consumer-" + consumer.route().fulfillmentType);
            t.setDaemon(false);
            t.start();
        }
        System.out.println("[app] consumers started");
    }

    private boolean isReady() {
        if (!producerReady.get() || !dbReady.get()) {
            return false;
        }
        for (FulfillmentConsumer consumer : consumers) {
            if (!consumer.isReady()) {
                return false;
            }
        }
        return true;
    }

    // ---- HTTP handlers -----------------------------------------------------

    private void handleHealth(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            if (isReady()) {
                sendJson(exchange, 200, "{\"status\":\"ok\"}");
            } else {
                sendJson(exchange, 503, "{\"status\":\"starting\"}");
            }
        } finally {
            exchange.close();
        }
    }

    private void handleOrders(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                return;
            }

            byte[] bodyBytes = exchange.getRequestBody().readAllBytes();
            String body = new String(bodyBytes, StandardCharsets.UTF_8);

            Event event;
            try {
                event = Event.parse(body);
            } catch (ValidationException ve) {
                sendJson(exchange, 400, "{\"error\":" + jsonString(ve.getMessage()) + "}");
                return;
            }

            boolean acked = publisher.publish(event.route.topic, event.eventId, body);
            if (!acked) {
                sendJson(exchange, 503, "{\"error\":\"kafka unavailable\"}");
                return;
            }

            sendJson(exchange, 202,
                    "{\"status\":\"accepted\",\"eventId\":" + jsonString(event.eventId) + "}");
        } catch (Exception e) {
            System.err.println("[app] /orders error: " + e);
            try {
                sendJson(exchange, 500, "{\"error\":\"internal error\"}");
            } catch (IOException ignore) {
                // ignore
            }
        } finally {
            exchange.close();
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

    private static String jsonString(String value) {
        if (value == null) {
            return "\"\"";
        }
        return "\"" + new String(JsonStringEncoder.getInstance().quoteAsString(value)) + "\"";
    }

    private void shutdown(HttpServer server) {
        System.out.println("[app] shutting down");
        server.stop(0);
        for (FulfillmentConsumer consumer : consumers) {
            consumer.shutdown();
        }
        publisher.close();
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}
