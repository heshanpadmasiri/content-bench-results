package tokenbench;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

import com.sun.net.httpserver.HttpExchange;

/**
 * Small helpers for reading request bodies and writing responses on top of the
 * JDK's built-in {@link com.sun.net.httpserver.HttpServer}.
 */
public final class Http {

    private Http() {
    }

    /** Fully read a request body into a byte array. */
    public static byte[] readBody(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            return in.readAllBytes();
        }
    }

    /** Send a response with an explicit content type and body. */
    public static void send(HttpExchange exchange, int status, byte[] body, String contentType)
            throws IOException {
        byte[] payload = body == null ? new byte[0] : body;
        if (contentType != null && payload.length > 0) {
            exchange.getResponseHeaders().set("Content-Type", contentType);
        }
        // For empty bodies a length of -1 tells the server to send no body at all.
        long len = payload.length == 0 ? -1 : payload.length;
        exchange.sendResponseHeaders(status, len);
        if (payload.length > 0) {
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        } else {
            exchange.close();
        }
    }

    /** Send an empty-bodied response with the given status. */
    public static void sendEmpty(HttpExchange exchange, int status) throws IOException {
        send(exchange, status, new byte[0], null);
    }

    /** Send a plain-text response. */
    public static void sendText(HttpExchange exchange, int status, String text) throws IOException {
        send(exchange, status, text.getBytes(StandardCharsets.UTF_8), "text/plain; charset=utf-8");
    }
}
