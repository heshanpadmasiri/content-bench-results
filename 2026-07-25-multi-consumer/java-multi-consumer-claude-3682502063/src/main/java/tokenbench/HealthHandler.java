package tokenbench;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import java.io.IOException;

/**
 * Handles {@code GET /health}. Returns 200 only once Kafka, all databases, and
 * all consumers are ready; otherwise 503.
 */
public final class HealthHandler implements HttpHandler {
    private final Readiness readiness;

    public HealthHandler(Readiness readiness) {
        this.readiness = readiness;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (readiness.isReady()) {
                HttpUtil.sendJson(exchange, 200, "{\"status\":\"ok\"}");
            } else {
                HttpUtil.sendJson(exchange, 503, "{\"status\":\"starting\"}");
            }
        } finally {
            exchange.close();
        }
    }
}
