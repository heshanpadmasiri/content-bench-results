package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;

/**
 * Validates an order event JSON document against the ingestion contract and, on
 * success, extracts the typed fields needed for persistence.
 */
public final class EventValidator {
    private static final Pattern CURRENCY = Pattern.compile("^[A-Z]{3}$");

    private EventValidator() {
    }

    /** Result of a validation attempt. Exactly one of {@code event}/{@code error} is set. */
    public static final class Result {
        public final ValidatedEvent event;
        public final String error;

        private Result(ValidatedEvent event, String error) {
            this.event = event;
            this.error = error;
        }

        public boolean ok() {
            return event != null;
        }

        static Result ok(ValidatedEvent e) {
            return new Result(e, null);
        }

        static Result fail(String msg) {
            return new Result(null, msg);
        }
    }

    /** Typed, validated projection of an event plus its exact raw JSON payload. */
    public static final class ValidatedEvent {
        public final String eventId;
        public final String orderId;
        public final OffsetDateTime occurredAt;
        public final String customerId;
        public final BigDecimal totalAmount;
        public final String currency;
        public final Route route;
        public final String rawPayload;

        ValidatedEvent(String eventId, String orderId, OffsetDateTime occurredAt, String customerId,
                       BigDecimal totalAmount, String currency, Route route, String rawPayload) {
            this.eventId = eventId;
            this.orderId = orderId;
            this.occurredAt = occurredAt;
            this.customerId = customerId;
            this.totalAmount = totalAmount;
            this.currency = currency;
            this.route = route;
            this.rawPayload = rawPayload;
        }
    }

    public static Result validate(JsonNode root, String rawPayload) {
        if (root == null || !root.isObject()) {
            return Result.fail("request body must be a JSON object");
        }

        String eventId = requireNonEmptyString(root, "eventId");
        if (eventId == null) {
            return Result.fail("eventId must be a non-empty string");
        }
        String orderId = requireNonEmptyString(root, "orderId");
        if (orderId == null) {
            return Result.fail("orderId must be a non-empty string");
        }
        String customerId = requireNonEmptyString(root, "customerId");
        if (customerId == null) {
            return Result.fail("customerId must be a non-empty string");
        }

        JsonNode occurredAtNode = root.get("occurredAt");
        if (occurredAtNode == null || !occurredAtNode.isTextual()) {
            return Result.fail("occurredAt must be an RFC 3339 timestamp string");
        }
        OffsetDateTime occurredAt;
        try {
            occurredAt = OffsetDateTime.parse(occurredAtNode.asText());
        } catch (DateTimeParseException e) {
            return Result.fail("occurredAt must be an RFC 3339 timestamp");
        }

        JsonNode typeNode = root.get("fulfillmentType");
        if (typeNode == null || !typeNode.isTextual()) {
            return Result.fail("fulfillmentType must be one of shipment, store_pickup, digital");
        }
        Route route = Route.fromFulfillmentType(typeNode.asText());
        if (route == null) {
            return Result.fail("fulfillmentType must be one of shipment, store_pickup, digital");
        }

        JsonNode amountNode = root.get("totalAmount");
        if (amountNode == null || !amountNode.isNumber()) {
            return Result.fail("totalAmount must be a number >= 0");
        }
        BigDecimal totalAmount = amountNode.decimalValue();
        if (totalAmount.signum() < 0) {
            return Result.fail("totalAmount must be >= 0");
        }

        JsonNode currencyNode = root.get("currency");
        if (currencyNode == null || !currencyNode.isTextual()
                || !CURRENCY.matcher(currencyNode.asText()).matches()) {
            return Result.fail("currency must be exactly three uppercase ASCII letters");
        }
        String currency = currencyNode.asText();

        return Result.ok(new ValidatedEvent(eventId, orderId, occurredAt, customerId,
                totalAmount, currency, route, rawPayload));
    }

    private static String requireNonEmptyString(JsonNode root, String field) {
        JsonNode n = root.get(field);
        if (n == null || !n.isTextual()) {
            return null;
        }
        String v = n.asText();
        return v.isEmpty() ? null : v;
    }
}
