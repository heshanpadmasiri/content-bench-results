// Allowed fulfillment routes. cloneWithType rejects any other value.
enum FulfillmentType {
    SHIPMENT = "shipment",
    STORE_PICKUP = "store_pickup",
    DIGITAL = "digital"
}

// Inbound order event. Open record so additional properties are tolerated and preserved.
type OrderEvent record {
    string eventId;
    string orderId;
    string occurredAt;
    string customerId;
    FulfillmentType fulfillmentType;
    decimal totalAmount;
    string currency;
};

type AcceptedResponse record {|
    string status;
    string eventId;
|};
