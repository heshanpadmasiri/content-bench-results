// Order event decoding and validation.
//
// The same validation logic is used on the HTTP ingestion path (to reject
// malformed requests) and on the consumer path (to defend against bad records).

import ballerina/time;

// Distinct error raised when an event fails validation.
type ValidationError distinct error;

// A fully validated order event. `raw` holds the exact original JSON text so it
// can be persisted verbatim (preserving any additional properties).
type OrderEvent record {|
    string eventId;
    string orderId;
    string occurredAt;
    string customerId;
    decimal totalAmount;
    string currency;
    string fulfillmentType;
    string raw;
|};

// Parses `raw` JSON text and validates it against the order-event contract.
// Returns a `ValidationError` for any malformed or invalid input.
isolated function parseAndValidate(string raw) returns OrderEvent|ValidationError {
    json parsed;
    do {
        parsed = check raw.fromJsonString();
    } on fail {
        return error ValidationError("request body is not valid JSON");
    }

    if parsed !is map<json> {
        return error ValidationError("request body must be a JSON object");
    }
    map<json> obj = parsed;

    string eventId = check requireNonEmptyString(obj, "eventId");
    string orderId = check requireNonEmptyString(obj, "orderId");
    string customerId = check requireNonEmptyString(obj, "customerId");

    // occurredAt must be an RFC 3339 timestamp.
    json occurredAtJson = obj["occurredAt"];
    if occurredAtJson !is string {
        return error ValidationError("occurredAt must be a string");
    }
    if !isRfc3339(occurredAtJson) {
        return error ValidationError("occurredAt must be an RFC 3339 timestamp");
    }

    // fulfillmentType must be one of the three known values.
    json ftJson = obj["fulfillmentType"];
    if ftJson !is string || topicFor(ftJson) is () {
        return error ValidationError("fulfillmentType must be shipment, store_pickup, or digital");
    }
    string fulfillmentType = ftJson;

    // totalAmount must be a JSON number >= 0.
    json amountJson = obj["totalAmount"];
    decimal totalAmount;
    if amountJson is int|decimal {
        totalAmount = <decimal>amountJson;
    } else if amountJson is float {
        totalAmount = <decimal>amountJson;
    } else {
        return error ValidationError("totalAmount must be a number");
    }
    if totalAmount < 0d {
        return error ValidationError("totalAmount must be >= 0");
    }

    // currency must be exactly three uppercase ASCII letters.
    json currencyJson = obj["currency"];
    if currencyJson !is string || !isThreeUppercaseAscii(currencyJson) {
        return error ValidationError("currency must be three uppercase ASCII letters");
    }

    return {
        eventId,
        orderId,
        occurredAt: occurredAtJson,
        customerId,
        totalAmount,
        currency: currencyJson,
        fulfillmentType,
        raw
    };
}

// Returns the value of a required non-empty string field.
isolated function requireNonEmptyString(map<json> obj, string key) returns string|ValidationError {
    json value = obj[key];
    if value is string && value.length() > 0 {
        return value;
    }
    return error ValidationError(string `${key} must be a non-empty string`);
}

// Validates an RFC 3339 timestamp, accepting both `Z` and numeric offsets.
isolated function isRfc3339(string value) returns boolean {
    if time:utcFromString(value) is time:Utc {
        return true;
    }
    return time:civilFromString(value) is time:Civil;
}

// True when `s` is exactly three uppercase ASCII letters (A-Z).
isolated function isThreeUppercaseAscii(string s) returns boolean {
    if s.length() != 3 {
        return false;
    }
    foreach string:Char c in s {
        if c < "A" || c > "Z" {
            return false;
        }
    }
    return true;
}
