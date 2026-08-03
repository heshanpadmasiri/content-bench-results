import ballerina/time;

// Parse raw request bytes into a validated OrderEvent, or return an error for a 400.
function parseAndValidate(byte[] rawBody) returns OrderEvent|error {
    string bodyText = check string:fromBytes(rawBody);
    json bodyJson = check bodyText.fromJsonString();
    OrderEvent event = check bodyJson.cloneWithType(OrderEvent);
    check validateEvent(event);
    return event;
}

function validateEvent(OrderEvent event) returns error? {
    if event.eventId.length() == 0 {
        return error("eventId must be a non-empty string");
    }
    if event.orderId.length() == 0 {
        return error("orderId must be a non-empty string");
    }
    if event.customerId.length() == 0 {
        return error("customerId must be a non-empty string");
    }
    time:Utc|time:Error parsedTime = time:utcFromString(event.occurredAt);
    if parsedTime is time:Error {
        return error("occurredAt must be an RFC 3339 timestamp");
    }
    if event.totalAmount < 0d {
        return error("totalAmount must be greater than or equal to zero");
    }
    if !isThreeUpperLetters(currencyCode = event.currency) {
        return error("currency must be exactly three uppercase ASCII letters");
    }
}

function isThreeUpperLetters(string currencyCode) returns boolean {
    int[] codePoints = currencyCode.toCodePointInts();
    if codePoints.length() != 3 {
        return false;
    }
    foreach int codePoint in codePoints {
        if codePoint < 65 || codePoint > 90 {
            return false;
        }
    }
    return true;
}
