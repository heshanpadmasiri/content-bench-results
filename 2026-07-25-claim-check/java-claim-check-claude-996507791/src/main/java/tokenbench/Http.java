package tokenbench;

import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * Small helpers for reading request bodies and writing responses over the JDK's built-in HTTP server.
 */
final class Http {

    private Http() {
    }

    /** Read the entire request body into a byte array. */
    static byte[] readBody(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            return in.readAllBytes();
        }
    }

    /** Send a response with no body (used for 202/400/404/502 and health failures). */
    static void sendEmpty(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
        exchange.close();
    }

    /** Send a response with the given body bytes and content type. */
    static void send(HttpExchange exchange, int status, byte[] body, String contentType) throws IOException {
        if (contentType != null && !contentType.isEmpty()) {
            exchange.getResponseHeaders().set("Content-Type", contentType);
        }
        byte[] payload = body != null ? body : new byte[0];
        if (payload.length == 0) {
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
            return;
        }
        exchange.sendResponseHeaders(status, payload.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(payload);
        }
    }

    /** Send a short text response. */
    static void sendText(HttpExchange exchange, int status, String text) throws IOException {
        send(exchange, status, text.getBytes(java.nio.charset.StandardCharsets.UTF_8), "text/plain; charset=utf-8");
    }

    /**
     * Map a downstream call result onto the response semantics shared by both services:
     * <ul>
     *   <li>downstream 2xx &rarr; 202 with an empty body</li>
     *   <li>downstream 4xx/5xx &rarr; relay the exact status and body</li>
     *   <li>downstream unreachable &rarr; 502</li>
     * </ul>
     */
    static void relay(HttpExchange exchange, Downstream.Result result) throws IOException {
        if (!result.reachable()) {
            sendEmpty(exchange, 502);
            return;
        }
        if (result.is2xx()) {
            sendEmpty(exchange, 202);
            return;
        }
        send(exchange, result.status(), result.body(), result.contentType());
    }
}
