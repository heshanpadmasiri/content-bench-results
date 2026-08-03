import ballerina/constraint;

// The three supported fulfillment routes. Any other value fails data binding
// with an HTTP 400 automatically.
public enum FulfillmentType {
    shipment,
    store_pickup,
    digital
}

// Incoming order event. Declared as an open readonly record so that additional
// properties are accepted and preserved. Field-level constraints are validated
// automatically by the HTTP data binder; a violation yields an HTTP 400 and the
// resource body is never executed.
public type OrderEvent readonly & record {
    @constraint:String {minLength: 1}
    string eventId;
    @constraint:String {minLength: 1}
    string orderId;
    @constraint:String {minLength: 1}
    string occurredAt;
    @constraint:String {minLength: 1}
    string customerId;
    FulfillmentType fulfillmentType;
    @constraint:Number {minValue: 0}
    decimal totalAmount;
    @constraint:String {pattern: re `^[A-Z]{3}$`}
    string currency;
};

// Response body for a successfully accepted event.
public type AcceptedResponse record {|
    string status;
    string eventId;
|};
