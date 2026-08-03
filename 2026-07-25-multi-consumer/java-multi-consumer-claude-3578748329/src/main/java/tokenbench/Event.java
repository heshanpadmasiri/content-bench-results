package tokenbench;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A validated fulfillment order event. Instances are only created by
 * {@link #parse(String)}, which enforces the required schema. The original
 * raw JSON body is preserved verbatim in {@link #rawJson} so it can be
 * republished / stored without loss of additional properties.
 */
public final class Event {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            // Reject bodies with extra content after the first JSON value
            // (e.g. two concatenated objects) instead of silently ignoring it.
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private static final Pattern CURRENCY = Pattern.compile("[A-Z]{3}");

    public final String eventId;
    public final String orderId;
    public final OffsetDateTime occurredAt;
    public final String customerId;
    public final BigDecimal totalAmount;
    public final String currency;
    public final Route route;
    public final String rawJson;

    private Event(String eventId, String orderId, OffsetDateTime occurredAt, String customerId,
                  BigDecimal totalAmount, String currency, Route route, String rawJson) {
        this.eventId = eventId;
        this.orderId = orderId;
        this.occurredAt = occurredAt;
        this.customerId = customerId;
        this.totalAmount = totalAmount;
        this.currency = currency;
        this.route = route;
        this.rawJson = rawJson;
    }

    /**
     * Parses and validates a raw JSON body.
     *
     * @throws ValidationException if the body is not a JSON object or any field
     *                             violates the required schema.
     */
    public static Event parse(String rawJson) throws ValidationException {
        JsonNode node;
        try {
            node = MAPPER.readValue(rawJson, JsonNode.class);
        } catch (Exception e) {
            throw new ValidationException("body is not valid JSON");
        }
        if (node == null || !node.isObject()) {
            throw new ValidationException("body must be a JSON object");
        }

        String eventId = requireNonEmptyString(node, "eventId");
        String orderId = requireNonEmptyString(node, "orderId");
        String customerId = requireNonEmptyString(node, "customerId");

        String occurredAtStr = requireNonEmptyString(node, "occurredAt");
        OffsetDateTime occurredAt;
        try {
            occurredAt = OffsetDateTime.parse(occurredAtStr);
        } catch (Exception e) {
            throw new ValidationException("occurredAt must be an RFC 3339 timestamp");
        }

        String type = requireNonEmptyString(node, "fulfillmentType");
        Route route = Route.byType(type);
        if (route == null) {
            throw new ValidationException("fulfillmentType must be shipment, store_pickup, or digital");
        }

        JsonNode amountNode = node.get("totalAmount");
        if (amountNode == null || !amountNode.isNumber()) {
            throw new ValidationException("totalAmount must be a JSON number");
        }
        BigDecimal totalAmount = amountNode.decimalValue();
        if (totalAmount.signum() < 0) {
            throw new ValidationException("totalAmount must be >= 0");
        }

        JsonNode currencyNode = node.get("currency");
        if (currencyNode == null || !currencyNode.isTextual()
                || !CURRENCY.matcher(currencyNode.asText()).matches()) {
            throw new ValidationException("currency must be exactly three uppercase ASCII letters");
        }

        return new Event(eventId, orderId, occurredAt, customerId, totalAmount,
                currencyNode.asText(), route, rawJson);
    }

    private static String requireNonEmptyString(JsonNode node, String field) throws ValidationException {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual() || value.asText().isEmpty()) {
            throw new ValidationException(field + " must be a non-empty string");
        }
        return value.asText();
    }
}
