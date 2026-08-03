import ballerina/lang.regexp;
import ballerina/time;

final regexp:RegExp currencyPattern = re `[A-Z]{3}`;

// Parse and validate a raw JSON body into an OrderEvent. Returns an error for
// any malformed or invalid input so callers can respond with HTTP 400.
function parseAndValidate(string rawBody) returns OrderEvent|error {
    json parsedJson = check rawBody.fromJsonString();
    OrderEvent event = check parsedJson.cloneWithType(OrderEvent);

    if event.eventId.length() == 0 {
        return error("eventId must be a non-empty string");
    }
    if event.orderId.length() == 0 {
        return error("orderId must be a non-empty string");
    }
    if event.customerId.length() == 0 {
        return error("customerId must be a non-empty string");
    }

    string occurredAt = event.occurredAt;
    time:Utc _ = check time:utcFromString(occurredAt);

    string fulfillmentType = event.fulfillmentType;
    if fulfillmentType != typeShipment && fulfillmentType != typeStorePickup
            && fulfillmentType != typeDigital {
        return error("fulfillmentType must be shipment, store_pickup or digital");
    }

    decimal totalAmount = event.totalAmount;
    if totalAmount < 0d {
        return error("totalAmount must be greater than or equal to zero");
    }

    string currency = event.currency;
    boolean currencyValid = currencyPattern.isFullMatch(currency);
    if !currencyValid {
        return error("currency must be exactly three uppercase ASCII letters");
    }

    return event;
}
