package tokenbench;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Minimal HTTP server exposing {@code GET /health} for readiness checks.
 * Returns 200 once the consumer is ready, otherwise 503.
 */
final class HealthServer {

    private final HttpServer server;
    private final AtomicBoolean ready;

    HealthServer(int port, AtomicBoolean ready) throws IOException {
        this.ready = ready;
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        this.server.createContext("/health", this::handleHealth);
        this.server.setExecutor(null);
    }

    void start() {
        server.start();
    }

    void stop() {
        server.stop(0);
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            respond(exchange, 405, "method not allowed");
            return;
        }
        if (ready.get()) {
            respond(exchange, 200, "ok");
        } else {
            respond(exchange, 503, "not ready");
        }
    }

    private void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }
}
