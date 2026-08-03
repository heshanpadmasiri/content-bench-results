package tokenbench;

import com.fasterxml.jackson.core.io.JsonStringEncoder;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Handles {@code POST /orders}: validate, publish to Kafka, acknowledge. */
public final class OrdersHandler implements HttpHandler {
    private static final Logger LOG = LoggerFactory.getLogger(OrdersHandler.class);

    private final OrderPublisher publisher;
    private final ObjectMapper mapper = new ObjectMapper()
            // Reject bodies that contain more than a single JSON value, e.g. a
            // valid object followed by trailing content ("{...} {}").
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    public OrdersHandler(OrderPublisher publisher) {
        this.publisher = publisher;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                HttpUtil.sendJson(exchange, 405, "{\"error\":\"method not allowed\"}");
                return;
            }

            byte[] bodyBytes = HttpUtil.readBody(exchange);
            String rawBody = new String(bodyBytes, StandardCharsets.UTF_8);

            JsonNode root;
            try {
                root = mapper.readValue(rawBody, JsonNode.class);
            } catch (Exception parseError) {
                HttpUtil.sendJson(exchange, 400, "{\"error\":\"malformed JSON\"}");
                return;
            }

            EventValidator.Result result = EventValidator.validate(root, rawBody);
            if (!result.ok()) {
                HttpUtil.sendJson(exchange, 400,
                        "{\"error\":\"" + escape(result.error) + "\"}");
                return;
            }

            EventValidator.ValidatedEvent ev = result.event;
            // Publish the exact raw request body to the route's topic, keyed by
            // eventId, and wait for the broker acknowledgement.
            boolean acked = publisher.publishAndWait(ev.route.topic, ev.eventId, rawBody);
            if (!acked) {
                HttpUtil.sendEmpty(exchange, 503);
                return;
            }

            HttpUtil.sendJson(exchange, 202,
                    "{\"status\":\"accepted\",\"eventId\":\"" + escape(ev.eventId) + "\"}");
        } catch (Exception e) {
            LOG.error("unexpected error handling /orders", e);
            try {
                HttpUtil.sendEmpty(exchange, 500);
            } catch (IOException ignore) {
                // response may already be committed
            }
        } finally {
            exchange.close();
        }
    }

    private static String escape(String s) {
        if (s == null) {
            return "";
        }
        return new String(JsonStringEncoder.getInstance().quoteAsString(s));
    }
}
