import ballerina/constraint;
import ballerina/lang.runtime;
import ballerina/log;
import ballerina/sql;
import ballerina/time;
import ballerinax/kafka;
import ballerinax/postgresql;

// Shared consumer configuration: same group, manual commit, SASL credentials.
isolated function consumerConfig() returns kafka:ConsumerConfiguration => {
    groupId: consumerGroup,
    autoCommit: false,
    offsetReset: kafka:OFFSET_RESET_EARLIEST,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        mechanism: kafka:AUTH_SASL_PLAIN,
        username: kafkaUsername,
        password: kafkaPassword
    }
};

// Cheap round-trip used to prove a database connection is live at startup.
isolated function verifyDb(postgresql:Client dbClient) returns error? {
    int _ = check dbClient->queryRow(`SELECT 1`);
}

// Resolve the destination topic purely from the top-level fulfillmentType.
isolated function topicFor(FulfillmentType fulfillmentType) returns string {
    match fulfillmentType {
        SHIPMENT => {
            return shipmentTopic;
        }
        STORE_PICKUP => {
            return pickupTopic;
        }
        _ => {
            return digitalTopic;
        }
    }
}

// Decode raw bytes into a validated OrderEvent. Any failure here means the
// request is malformed/invalid and must be rejected (HTTP 400) without any
// side effects. `constraint:validate` performs structural binding plus all the
// declared field constraints; the RFC 3339 check is done explicitly.
isolated function decodeEvent(byte[] raw) returns [OrderEvent, json]|error {
    string text = check string:fromBytes(raw);
    json payload = check text.fromJsonString();
    if payload !is map<json> {
        return error("request body must be a JSON object");
    }
    OrderEvent event = check constraint:validate(payload, OrderEvent);
    time:Utc _ = check time:utcFromString(event.occurredAt);
    return [event, payload];
}

// Continuously poll one topic and persist every record to its database.
isolated function runConsumer(kafka:Consumer consumer, postgresql:Client dbClient,
        string routeName) {
    while true {
        kafka:BytesConsumerRecord[]|kafka:Error records = consumer->poll(1);
        if records is kafka:Error {
            log:printError("kafka poll failed", 'error = records, route = routeName);
            runtime:sleep(1);
            continue;
        }
        if records.length() == 0 {
            continue;
        }
        foreach kafka:BytesConsumerRecord rec in records {
            handleRecord(dbClient, rec.value, routeName);
        }
        // Commit only after every record in the batch has been durably stored.
        kafka:Error? commitResult = consumer->'commit();
        if commitResult is kafka:Error {
            log:printError("offset commit failed", 'error = commitResult, route = routeName);
        }
    }
}

// Store a single record. Database failures are retried indefinitely (with
// capped backoff) so the event is never lost before the offset is committed.
// A record that cannot even be decoded is a poison message: it is logged and
// skipped so it does not block the partition forever.
isolated function handleRecord(postgresql:Client dbClient, byte[] value, string routeName) {
    [OrderEvent, json]|error decoded = decodeEvent(value);
    if decoded is error {
        log:printError("skipping undecodable record", 'error = decoded, route = routeName);
        return;
    }
    [OrderEvent, json] [event, payload] = decoded;

    int attempt = 0;
    while true {
        error? result = insertEvent(dbClient, event, payload);
        if result is () {
            return;
        }
        attempt += 1;
        decimal backoff = attempt < 5 ? <decimal>attempt : 5;
        log:printError("db insert failed; retrying", 'error = result,
                route = routeName, eventId = event.eventId, attempt = attempt);
        runtime:sleep(backoff);
    }
}

// Idempotent insert keyed on event_id. A duplicate delivery leaves exactly one
// row. The full event JSON is stored in the JSONB payload column.
isolated function insertEvent(postgresql:Client dbClient, OrderEvent event, json payload)
        returns error? {
    sql:ParameterizedQuery query = `
        INSERT INTO fulfillment_events
            (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
        VALUES
            (${event.eventId}, ${event.orderId}, ${event.occurredAt}::timestamptz,
             ${event.customerId}, ${event.totalAmount}, ${event.currency},
             ${new postgresql:JsonBinaryValue(payload)})
        ON CONFLICT (event_id) DO NOTHING`;
    _ = check dbClient->execute(query);
}
