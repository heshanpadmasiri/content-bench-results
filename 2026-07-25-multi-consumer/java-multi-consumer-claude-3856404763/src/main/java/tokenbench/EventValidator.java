package tokenbench;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;

/**
 * Validates the order event schema. Used both by HTTP ingestion and by the
 * consumers when decoding records.
 */
public final class EventValidator {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern CURRENCY = Pattern.compile("^[A-Z]{3}$");

    private EventValidator() {}

    /** Result of a validation attempt. */
    public static final class Result {
        public final boolean valid;
        public final String error;
        public final JsonNode node;
        public final String eventId;
        public final String orderId;
        public final String customerId;
        public final OffsetDateTime occurredAt;
        public final Config.Route route;
        public final BigDecimal totalAmount;
        public final String currency;

        private Result(boolean valid, String error, JsonNode node, String eventId, String orderId,
                       String customerId, OffsetDateTime occurredAt, Config.Route route,
                       BigDecimal totalAmount, String currency) {
            this.valid = valid;
            this.error = error;
            this.node = node;
            this.eventId = eventId;
            this.orderId = orderId;
            this.customerId = customerId;
            this.occurredAt = occurredAt;
            this.route = route;
            this.totalAmount = totalAmount;
            this.currency = currency;
        }

        static Result invalid(String error) {
            return new Result(false, error, null, null, null, null, null, null, null, null);
        }
    }

    public static Result validate(byte[] rawBody) {
        JsonNode node;
        try (JsonParser parser = MAPPER.getFactory().createParser(rawBody)) {
            node = MAPPER.readTree(parser);
            // Reject any trailing content after the first JSON value
            // (e.g. "{...} {}"), which readTree would otherwise ignore.
            if (parser.nextToken() != null) {
                return Result.invalid("body must contain exactly one JSON value");
            }
        } catch (Exception e) {
            return Result.invalid("body is not valid JSON: " + e.getMessage());
        }
        if (node == null || !node.isObject()) {
            return Result.invalid("body must be a JSON object");
        }

        String eventId = nonEmptyString(node, "eventId");
        if (eventId == null) {
            return Result.invalid("eventId must be a non-empty string");
        }
        String orderId = nonEmptyString(node, "orderId");
        if (orderId == null) {
            return Result.invalid("orderId must be a non-empty string");
        }
        String customerId = nonEmptyString(node, "customerId");
        if (customerId == null) {
            return Result.invalid("customerId must be a non-empty string");
        }

        JsonNode occurredNode = node.get("occurredAt");
        if (occurredNode == null || !occurredNode.isTextual()) {
            return Result.invalid("occurredAt must be an RFC 3339 timestamp string");
        }
        OffsetDateTime occurredAt;
        try {
            occurredAt = OffsetDateTime.parse(occurredNode.asText());
        } catch (DateTimeParseException e) {
            return Result.invalid("occurredAt is not a valid RFC 3339 timestamp");
        }

        JsonNode typeNode = node.get("fulfillmentType");
        if (typeNode == null || !typeNode.isTextual()) {
            return Result.invalid("fulfillmentType is required");
        }
        Config.Route route = Config.Route.fromFulfillmentType(typeNode.asText());
        if (route == null) {
            return Result.invalid("fulfillmentType must be one of shipment, store_pickup, digital");
        }

        JsonNode amountNode = node.get("totalAmount");
        if (amountNode == null || !amountNode.isNumber()) {
            return Result.invalid("totalAmount must be a JSON number");
        }
        BigDecimal totalAmount = amountNode.decimalValue();
        if (totalAmount.signum() < 0) {
            return Result.invalid("totalAmount must be >= 0");
        }

        JsonNode currencyNode = node.get("currency");
        if (currencyNode == null || !currencyNode.isTextual()
                || !CURRENCY.matcher(currencyNode.asText()).matches()) {
            return Result.invalid("currency must be exactly three uppercase ASCII letters");
        }

        return new Result(true, null, node, eventId, orderId, customerId, occurredAt,
                route, totalAmount, currencyNode.asText());
    }

    private static String nonEmptyString(JsonNode node, String field) {
        JsonNode v = node.get(field);
        if (v == null || !v.isTextual()) {
            return null;
        }
        String s = v.asText();
        return s.isEmpty() ? null : s;
    }
}
