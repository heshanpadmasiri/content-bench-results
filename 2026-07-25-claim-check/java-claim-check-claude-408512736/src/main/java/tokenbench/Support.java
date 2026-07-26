package tokenbench;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;

/**
 * Shared helpers for the two claim-check HTTP services: JSON handling,
 * request/response plumbing, downstream HTTP forwarding and field validation.
 */
final class Support {

    static final ObjectMapper MAPPER = new ObjectMapper();

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .version(HttpClient.Version.HTTP_1_1)
            .build();

    private Support() {
    }

    /** Result of forwarding a message to a downstream endpoint. */
    record DownstreamResult(int status, byte[] body, String contentType) {
    }

    /** Thrown when a downstream endpoint cannot be reached at all. */
    static final class UnreachableException extends Exception {
        UnreachableException(Throwable cause) {
            super(cause);
        }
    }

    /** POST the given JSON bytes to {@code url}; relay whatever it answers. */
    static DownstreamResult postJson(String url, byte[] json)
            throws UnreachableException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(json))
                .build();
        try {
            HttpResponse<byte[]> response = CLIENT.send(request, HttpResponse.BodyHandlers.ofByteArray());
            String contentType = response.headers().firstValue("Content-Type").orElse(null);
            return new DownstreamResult(response.statusCode(), response.body(), contentType);
        } catch (IOException e) {
            // Connection refused, DNS failure, timeout, reset, etc. => unreachable.
            throw new UnreachableException(e);
        }
    }

    static byte[] readBody(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            return in.readAllBytes();
        }
    }

    static void send(HttpExchange exchange, int status, byte[] body, String contentType) throws IOException {
        if (contentType != null) {
            exchange.getResponseHeaders().set("Content-Type", contentType);
        }
        if (body == null || body.length == 0) {
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        }
        exchange.close();
    }

    /** 202 Accepted with an empty body. */
    static void sendAccepted(HttpExchange exchange) throws IOException {
        send(exchange, 202, null, null);
    }

    /** 400 Bad Request with a short plain-text reason. */
    static void sendBadRequest(HttpExchange exchange, String reason) throws IOException {
        send(exchange, 400, reason.getBytes(StandardCharsets.UTF_8), "text/plain; charset=utf-8");
    }

    static void sendStatus(HttpExchange exchange, int status, String reason) throws IOException {
        send(exchange, status, reason.getBytes(StandardCharsets.UTF_8), "text/plain; charset=utf-8");
    }

    /**
     * Translate a downstream result into the caller-facing response:
     * any 2xx => 202 empty, any 4xx/5xx => relay status and body verbatim.
     */
    static void relay(HttpExchange exchange, DownstreamResult result) throws IOException {
        if (result.status() >= 200 && result.status() < 300) {
            sendAccepted(exchange);
        } else {
            send(exchange, result.status(), result.body(), result.contentType());
        }
    }

    static boolean isNonEmptyString(JsonNode parent, String field) {
        JsonNode node = parent.get(field);
        return node != null && node.isTextual() && !node.asText().trim().isEmpty();
    }

    static Optional<JsonNode> parseObject(byte[] body) {
        try (JsonParser parser = MAPPER.getFactory().createParser(body)) {
            JsonNode root = MAPPER.readTree(parser);
            if (root == null || !root.isObject()) {
                return Optional.empty();
            }
            // Reject anything after the first JSON value (e.g. "{...} {}") as malformed.
            if (parser.nextToken() != null) {
                return Optional.empty();
            }
            return Optional.of(root);
        } catch (IOException e) {
            return Optional.empty();
        }
    }
}
