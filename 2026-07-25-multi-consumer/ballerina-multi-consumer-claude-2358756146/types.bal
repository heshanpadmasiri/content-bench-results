// Inbound order event. Open record so additional properties are tolerated and
// preserved when the payload round-trips through cloneWithType.
type OrderEvent record {
    string eventId;
    string orderId;
    string customerId;
    string occurredAt;
    string fulfillmentType;
    decimal totalAmount;
    string currency;
};

type AcceptedResponse record {|
    string status;
    string eventId;
|};

type ErrorResponse record {|
    string message;
|};
