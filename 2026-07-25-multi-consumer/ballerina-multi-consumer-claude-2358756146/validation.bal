import ballerina/time;

// Validates the decoded event against the ingestion contract. Returns the
// validated OrderEvent, or an error describing the first violation.
function validateEvent(json payload) returns OrderEvent|error {
    OrderEvent event = check payload.cloneWithType(OrderEvent);

    string eventId = event.eventId;
    string orderId = event.orderId;
    string customerId = event.customerId;
    if eventId.trim().length() == 0 {
        return error("eventId must be a non-empty string");
    }
    if orderId.trim().length() == 0 {
        return error("orderId must be a non-empty string");
    }
    if customerId.trim().length() == 0 {
        return error("customerId must be a non-empty string");
    }

    string occurredAt = event.occurredAt;
    time:Utc|time:Error parsed = time:utcFromString(occurredAt);
    if parsed is time:Error {
        return error("occurredAt must be an RFC 3339 timestamp");
    }

    string fulfillmentType = event.fulfillmentType;
    if fulfillmentType != FULFILLMENT_SHIPMENT && fulfillmentType != FULFILLMENT_STORE_PICKUP
        && fulfillmentType != FULFILLMENT_DIGITAL {
        return error("fulfillmentType must be shipment, store_pickup, or digital");
    }

    decimal totalAmount = event.totalAmount;
    if totalAmount < 0d {
        return error("totalAmount must be greater than or equal to zero");
    }

    string currency = event.currency;
    if !isThreeUppercaseLetters(currency) {
        return error("currency must be exactly three uppercase ASCII letters");
    }

    return event;
}

function isThreeUppercaseLetters(string value) returns boolean {
    if value.length() != 3 {
        return false;
    }
    foreach int index in 0 ..< 3 {
        string char = value.substring(index, index + 1);
        if char < "A" || char > "Z" {
            return false;
        }
    }
    return true;
}
