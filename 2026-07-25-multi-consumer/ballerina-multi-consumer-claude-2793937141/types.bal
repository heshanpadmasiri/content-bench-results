// Inbound order event. Open record so additional properties are tolerated and
// preserved. Field names bind to the exact wire JSON keys.
public type OrderEvent record {
    string eventId;
    string orderId;
    string occurredAt;
    string customerId;
    string fulfillmentType;
    decimal totalAmount;
    string currency;
};

public type AcceptedResponse record {|
    string status;
    string eventId;
|};

public type ErrorResponse record {|
    string 'error;
|};
