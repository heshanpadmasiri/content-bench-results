package tokenbench;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import com.sun.net.httpserver.HttpExchange;

/**
 * Forwards a JSON body to a downstream endpoint and maps the downstream result
 * onto the response contract shared by both services:
 *
 * <ul>
 *   <li>downstream 2xx           -&gt; 202 with an empty body</li>
 *   <li>downstream 4xx / 5xx     -&gt; relay the exact status and body</li>
 *   <li>downstream unreachable   -&gt; 502</li>
 * </ul>
 */
public final class Forwarder {

    /** Outcome of a downstream POST. */
    public static final class Result {
        public final boolean reachable;
        public final int status;
        public final byte[] body;
        public final String contentType;

        private Result(boolean reachable, int status, byte[] body, String contentType) {
            this.reachable = reachable;
            this.status = status;
            this.body = body;
            this.contentType = contentType;
        }

        static Result unreachable() {
            return new Result(false, 0, new byte[0], null);
        }

        static Result of(int status, byte[] body, String contentType) {
            return new Result(true, status, body, contentType);
        }

        public boolean is2xx() {
            return reachable && status >= 200 && status < 300;
        }
    }

    private final HttpClient client;

    public Forwarder(HttpClient client) {
        this.client = client;
    }

    /** POST the given JSON bytes to {@code url}. */
    public Result post(String url, byte[] json) {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(json))
                .build();
        try {
            HttpResponse<byte[]> response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
            String ct = response.headers().firstValue("Content-Type").orElse(null);
            return Result.of(response.statusCode(), response.body(), ct);
        } catch (IOException e) {
            // Connection refused, reset, timeout on connect, etc. -> treat as unreachable.
            return Result.unreachable();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Result.unreachable();
        }
    }

    /**
     * Write the standard response for a downstream result. Returns {@code true}
     * when the downstream returned a 2xx (used by Service B to decide whether to
     * delete the claim).
     */
    public static boolean relay(HttpExchange exchange, Result result) throws IOException {
        if (!result.reachable) {
            Http.sendEmpty(exchange, 502);
            return false;
        }
        if (result.is2xx()) {
            Http.sendEmpty(exchange, 202);
            return true;
        }
        Http.send(exchange, result.status, result.body, result.contentType);
        return false;
    }
}
