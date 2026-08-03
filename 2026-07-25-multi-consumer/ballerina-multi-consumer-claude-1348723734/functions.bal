import ballerina/constraint;
import ballerina/lang.runtime;
import ballerina/log;
import ballerina/sql;
import ballerina/time;
import ballerinax/kafka;
import ballerinax/postgresql;

// Resolve the Kafka topic for a fulfillment type.
isolated function topicFor(FulfillmentType fulfillmentType) returns string {
    match fulfillmentType {
        shipment => {
            return TOPIC_SHIPMENT;
        }
        store_pickup => {
            return TOPIC_PICKUP;
        }
        _ => {
            return TOPIC_DIGITAL;
        }
    }
}

// Build a consumer configuration for a single topic using the shared group and SASL credentials.
isolated function consumerConfig(string topic) returns kafka:ConsumerConfiguration => {
    groupId: kafkaGroupId,
    topics: [topic],
    autoCommit: false,
    offsetReset: kafka:OFFSET_RESET_EARLIEST,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        mechanism: kafka:AUTH_SASL_PLAIN,
        username: kafkaUsername,
        password: kafkaPassword
    }
};

// Process a polled batch and commit the offset only after every record is durably persisted.
isolated function handleRecords(postgresql:Client db, kafka:Caller caller,
        kafka:BytesConsumerRecord[] records) returns error? {
    foreach kafka:BytesConsumerRecord rec in records {
        OrderEvent|error event = validateOrder(rec.value);
        if event is error {
            // Malformed/invalid events cannot be persisted; skip so they don't block the partition.
            log:printError("skipping invalid event", event);
            continue;
        }

        // Retry database failures without committing (and thus without losing the event).
        int attempts = 0;
        while true {
            error? outcome = insertEvent(db, event);
            if outcome is () {
                break;
            }
            attempts += 1;
            if attempts >= 60 {
                // Give up on this poll without committing; the batch will be redelivered.
                log:printError("failed to persist event after retries", outcome);
                return outcome;
            }
            runtime:sleep(0.5);
        }
    }
    check caller->'commit();
}

// Decode raw bytes into a fully validated OrderEvent.
// Enforces JSON shape, field types, constraint rules, and an RFC 3339 occurredAt.
isolated function validateOrder(byte[] value) returns OrderEvent|error {
    string text = check string:fromBytes(value);
    json j = check text.fromJsonString();
    OrderEvent event = check j.cloneWithType();
    OrderEvent validated = check constraint:validate(event);
    _ = check time:utcFromString(validated.occurredAt);
    return validated;
}

// Idempotent insert keyed on event_id. Duplicate deliveries leave exactly one row.
isolated function insertEvent(postgresql:Client db, OrderEvent event) returns error? {
    postgresql:JsonBinaryValue payload = new (event.toJson());
    sql:ParameterizedQuery query = `
        INSERT INTO fulfillment_events
            (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
        VALUES
            (${event.eventId}, ${event.orderId}, ${event.occurredAt}::timestamptz,
             ${event.customerId}, ${event.totalAmount}, ${event.currency}, ${payload})
        ON CONFLICT (event_id) DO NOTHING`;
    _ = check db->execute(query);
}
