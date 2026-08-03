import ballerina/constraint;
import ballerina/http;
import ballerinax/kafka;

// Allowed fulfillment types. The enum member names are the exact wire values.
public enum FulfillmentType {
    shipment,
    store_pickup,
    digital
}

// Incoming order event. Open record so additional properties are preserved.
// Runtime data binding + constraint validation enforce the documented rules.
public type OrderEvent record {
    @constraint:String {minLength: 1}
    string eventId;
    @constraint:String {minLength: 1}
    string orderId;
    string occurredAt;
    @constraint:String {minLength: 1}
    string customerId;
    FulfillmentType fulfillmentType;
    @constraint:Number {minValue: 0}
    decimal totalAmount;
    @constraint:String {pattern: re `^[A-Z]{3}$`}
    string currency;
};

// Response body for a successfully accepted order.
type AcceptedResponse record {|
    string status;
    string eventId;
|};

type HealthResponse record {|
    string status;
|};

// HTTP ingestion service: GET /health and POST /orders on the configured port.
service / on new http:Listener(httpPort) {

    isolated resource function get health() returns HealthResponse|http:ServiceUnavailable {
        if isReady() {
            return {status: "ok"};
        }
        return http:SERVICE_UNAVAILABLE;
    }

    isolated resource function post orders(http:Request request)
            returns http:Accepted|http:BadRequest|http:ServiceUnavailable {
        // Read the exact raw bytes so the published record is byte-identical to the request.
        byte[]|error rawBody = request.getBinaryPayload();
        if rawBody is error {
            return http:BAD_REQUEST;
        }
        // Validate a parsed copy without mutating the raw bytes we publish.
        OrderEvent|error event = validateOrder(rawBody);
        if event is error {
            return http:BAD_REQUEST;
        }

        string topic = topicFor(event.fulfillmentType);

        // Publish the exact raw request body, keyed by eventId.
        // acks=all + sendWithMetadata blocks until the broker acknowledges.
        kafka:BytesProducerRecord rec = {
            topic: topic,
            key: event.eventId.toBytes(),
            value: rawBody
        };
        kafka:RecordMetadata|kafka:Error result = producer->sendWithMetadata(rec);
        if result is kafka:Error {
            return http:SERVICE_UNAVAILABLE;
        }

        AcceptedResponse body = {status: "accepted", eventId: event.eventId};
        return <http:Accepted>{body};
    }
}

// One consumer service per topic, bound to its route's database.
service on shipmentListener {
    isolated remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return handleRecords(shipmentDb, caller, records);
    }
}

service on pickupListener {
    isolated remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return handleRecords(pickupDb, caller, records);
    }
}

service on digitalListener {
    isolated remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return handleRecords(digitalDb, caller, records);
    }
}
