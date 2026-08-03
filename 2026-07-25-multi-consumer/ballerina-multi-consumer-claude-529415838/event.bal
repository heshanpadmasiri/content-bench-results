import ballerina/lang.regexp;
import ballerina/time;

// A validated fulfillment event. `payload` holds the complete event JSON so it
// can be persisted verbatim into the JSONB column.
type FulfillmentEvent record {|
    string eventId;
    string orderId;
    string occurredAt;
    string customerId;
    decimal totalAmount;
    string currency;
    string fulfillmentType;
    map<json> payload;
|};

final regexp:RegExp currencyPattern = re `^[A-Z]{3}$`;

// Parses and validates a raw JSON value into a FulfillmentEvent. Returns an
// error describing the first validation failure. Additional properties are
// preserved because the entire object is retained in `payload`.
isolated function validateEvent(json body) returns FulfillmentEvent|error {
    if body !is map<json> {
        return error("request body must be a JSON object");
    }
    map<json> obj = body;

    string eventId = check requireNonEmptyString(obj, "eventId");
    string orderId = check requireNonEmptyString(obj, "orderId");
    string customerId = check requireNonEmptyString(obj, "customerId");

    // occurredAt must be an RFC 3339 timestamp.
    json occurredAtJson = obj["occurredAt"];
    if occurredAtJson !is string {
        return error("occurredAt must be a string");
    }
    string occurredAt = occurredAtJson;
    time:Utc|time:Error parsed = time:utcFromString(occurredAt);
    if parsed is time:Error {
        return error("occurredAt must be a valid RFC 3339 timestamp");
    }

    // fulfillmentType must be one of the fixed set.
    json ftJson = obj["fulfillmentType"];
    if ftJson !is string {
        return error("fulfillmentType must be a string");
    }
    string fulfillmentType = ftJson;
    if fulfillmentType != FT_SHIPMENT && fulfillmentType != FT_PICKUP
            && fulfillmentType != FT_DIGITAL {
        return error("fulfillmentType must be one of shipment, store_pickup, digital");
    }

    // totalAmount must be a JSON number >= 0.
    json amountJson = obj["totalAmount"];
    decimal totalAmount;
    if amountJson is int {
        totalAmount = <decimal>amountJson;
    } else if amountJson is decimal {
        totalAmount = amountJson;
    } else if amountJson is float {
        totalAmount = <decimal>amountJson;
    } else {
        return error("totalAmount must be a number");
    }
    if totalAmount < 0d {
        return error("totalAmount must be greater than or equal to zero");
    }

    // currency must be exactly three uppercase ASCII letters.
    json currencyJson = obj["currency"];
    if currencyJson !is string {
        return error("currency must be a string");
    }
    string currency = currencyJson;
    if !currencyPattern.isFullMatch(currency) {
        return error("currency must be exactly three uppercase ASCII letters");
    }

    return {
        eventId,
        orderId,
        occurredAt,
        customerId,
        totalAmount,
        currency,
        fulfillmentType,
        payload: obj
    };
}

isolated function requireNonEmptyString(map<json> obj, string key) returns string|error {
    json value = obj[key];
    if value !is string {
        return error(string `${key} must be a string`);
    }
    if value.length() == 0 {
        return error(string `${key} must not be empty`);
    }
    return value;
}
