package tokenbench;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Performs the outbound HTTP POST to a downstream endpoint and classifies the result so callers
 * can map it onto the required response semantics.
 */
final class Downstream {

    private Downstream() {
    }

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    /**
     * The outcome of an outbound call.
     *
     * @param reachable   whether the downstream could be contacted at all
     * @param status      the HTTP status returned (only meaningful when {@code reachable})
     * @param body        the raw response body (only meaningful when {@code reachable})
     * @param contentType the response content type, or {@code null} when absent
     */
    record Result(boolean reachable, int status, byte[] body, String contentType) {

        static Result unreachable() {
            return new Result(false, 0, new byte[0], null);
        }

        boolean is2xx() {
            return status >= 200 && status < 300;
        }
    }

    /** POST the given JSON bytes. Returns an unreachable result if the endpoint cannot be contacted. */
    static Result postJson(String url, byte[] jsonBody) {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(jsonBody))
                .build();

        try {
            HttpResponse<byte[]> response = CLIENT.send(request, HttpResponse.BodyHandlers.ofByteArray());
            String contentType = response.headers().firstValue("Content-Type").orElse(null);
            byte[] body = response.body() != null ? response.body() : new byte[0];
            return new Result(true, response.statusCode(), body, contentType);
        } catch (IOException e) {
            // Connection refused, DNS failure, timeout at the socket layer, etc.
            return Result.unreachable();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Result.unreachable();
        }
    }
}
