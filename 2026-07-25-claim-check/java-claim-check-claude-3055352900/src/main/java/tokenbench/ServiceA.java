package tokenbench;

import java.io.IOException;
import java.util.UUID;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import redis.clients.jedis.JedisPool;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.SetParams;

/**
 * Service A — the claim producer.
 *
 * Validates an incoming user message, stashes only {@code userId} in Redis
 * under an opaque {@code messageId}, strips {@code userId} from the payload,
 * and forwards the claim-checked message to the intermediary.
 */
public final class ServiceA implements HttpHandler {

    private static final String[] ADDRESS_FIELDS =
            {"street", "city", "state", "postalCode", "country"};

    private final ObjectMapper mapper;
    private final JedisPool redis;
    private final Forwarder forwarder;

    public ServiceA(ObjectMapper mapper, JedisPool redis, Forwarder forwarder) {
        this.mapper = mapper;
        this.redis = redis;
        this.forwarder = forwarder;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                Http.sendEmpty(exchange, 405);
                return;
            }

            byte[] raw = Http.readBody(exchange);

            ObjectNode message = parseAndValidate(raw);
            if (message == null) {
                Http.sendEmpty(exchange, 400);
                return;
            }

            String userId = message.get("userId").asText();

            // 1. Opaque message id, never derived from / equal to the user id.
            String messageId = newMessageId(userId);

            // 2. Store only the userId, keyed by the message id, with a 5-minute TTL.
            String key = Config.CLAIM_KEY_PREFIX + messageId;
            try (Jedis jedis = redis.getResource()) {
                jedis.set(key, userId, new SetParams().ex(Config.CLAIM_TTL_SECONDS));
            }

            // 3. Drop userId, add messageId, keep everything else intact.
            message.remove("userId");
            message.put("messageId", messageId);

            // 4. Forward to the intermediary (userId is not part of this body).
            byte[] outbound = mapper.writeValueAsBytes(message);
            Forwarder.Result result = forwarder.post(Config.INTERMEDIARY_URL, outbound);
            Forwarder.relay(exchange, result);
        } catch (Exception e) {
            // Unexpected server-side failure.
            safe500(exchange);
        }
    }

    /**
     * Parse and validate the request body. Returns the mutable message node when
     * valid, or {@code null} when the input is malformed, invalid, or already
     * carries a top-level {@code messageId} / {@code deliveryAddress}.
     */
    private ObjectNode parseAndValidate(byte[] raw) {
        JsonNode root;
        try {
            root = mapper.readValue(raw, JsonNode.class);
        } catch (IOException e) {
            return null;
        }
        if (root == null || !root.isObject()) {
            return null;
        }
        ObjectNode obj = (ObjectNode) root;

        // Reject anything already claim-checked.
        if (obj.has("messageId") || obj.has("deliveryAddress")) {
            return null;
        }
        if (!isNonEmptyString(obj.get("userId")) || !isNonEmptyString(obj.get("userName"))) {
            return null;
        }
        JsonNode address = obj.get("userAddress");
        if (address == null || !address.isObject()) {
            return null;
        }
        for (String field : ADDRESS_FIELDS) {
            if (!isNonEmptyString(address.get(field))) {
                return null;
            }
        }
        return obj;
    }

    private static String newMessageId(String userId) {
        String candidate;
        do {
            candidate = "message-" + UUID.randomUUID().toString().replace("-", "");
        } while (candidate.equals(userId));
        return candidate;
    }

    private static boolean isNonEmptyString(JsonNode node) {
        return node != null && node.isTextual() && !node.asText().isEmpty();
    }

    private static void safe500(HttpExchange exchange) {
        try {
            Http.sendEmpty(exchange, 500);
        } catch (IOException ignored) {
            // nothing more we can do
        }
    }
}
