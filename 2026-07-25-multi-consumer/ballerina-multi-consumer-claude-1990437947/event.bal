// Order event model and validation. The record is intentionally open so that
// additional properties are preserved when the value is cloned from JSON; the
// raw request body is what actually gets published and persisted, so no field
// is ever dropped.

import ballerina/time;

// Validated view of an order event. Additional properties flow into the open
// rest field and are retained.
type OrderEvent record {
    string eventId;
    string orderId;
    string occurredAt;
    string customerId;
    string fulfillmentType;
    decimal totalAmount;
    string currency;
};

// Parse and validate a raw JSON body against the ingestion contract. Returns a
// typed, validated event on success or an error describing the first violation.
isolated function parseAndValidate(string rawBody) returns OrderEvent|error {
    json parsed = check rawBody.fromJsonString();
    if parsed !is map<json> {
        return error("request body must be a JSON object");
    }

    // cloneWithType enforces the presence and base types of every required
    // field: the string fields must be strings, totalAmount must be a JSON
    // number (convertible to decimal), etc. A JSON string in totalAmount, a
    // missing field, or a wrong type all fail here.
    OrderEvent event = check parsed.cloneWithType(OrderEvent);

    if event.eventId.trim().length() == 0 {
        return error("eventId must be a non-empty string");
    }
    if event.orderId.trim().length() == 0 {
        return error("orderId must be a non-empty string");
    }
    if event.customerId.trim().length() == 0 {
        return error("customerId must be a non-empty string");
    }

    // occurredAt must be a valid RFC 3339 timestamp.
    time:Utc _ = check time:utcFromString(event.occurredAt);

    if topicFor(event.fulfillmentType) is () {
        return error("fulfillmentType must be one of shipment, store_pickup, digital");
    }

    if event.totalAmount < 0d {
        return error("totalAmount must be greater than or equal to zero");
    }

    if !isThreeUpperAsciiLetters(event.currency) {
        return error("currency must be exactly three uppercase ASCII letters");
    }

    return event;
}

// True when the value is exactly three uppercase ASCII letters (A-Z).
isolated function isThreeUpperAsciiLetters(string value) returns boolean {
    int[] codePoints = value.toCodePointInts();
    if codePoints.length() != 3 {
        return false;
    }
    foreach int cp in codePoints {
        if cp < 0x41 || cp > 0x5A {
            return false;
        }
    }
    return true;
}
