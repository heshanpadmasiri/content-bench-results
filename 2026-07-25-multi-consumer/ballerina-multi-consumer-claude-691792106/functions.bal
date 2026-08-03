import ballerina/constraint;
import ballerina/lang.runtime;
import ballerina/log;
import ballerina/sql;
import ballerina/time;
import ballerinax/kafka;
import ballerinax/postgresql;

// Confirms a database connection is alive with a trivial query.
isolated function verifyDb(postgresql:Client db) returns error? {
    int _ = check db->queryRow(`SELECT 1`);
}

// Validates a decoded order event's fields beyond structural typing.
// Returns an error describing the first problem, or () when valid.
isolated function validateEvent(OrderEvent event) returns error? {
    OrderEvent _ = check constraint:validate(event);
    // occurredAt must be a valid RFC 3339 timestamp.
    time:Utc _ = check time:utcFromString(event.occurredAt);
}

// Decodes raw request bytes into a validated OrderEvent. Returns an error when
// the body is not JSON, does not match the expected shape/types/enum, violates
// a field constraint, or carries a non-RFC-3339 occurredAt.
isolated function decodeAndValidate(byte[] rawBody) returns OrderEvent|error {
    string content = check string:fromBytes(rawBody);
    json parsed = check content.fromJsonString();
    OrderEvent event = check parsed.cloneWithType();
    check validateEvent(event);
    return event;
}

// Inserts an event idempotently using event_id as the identity. A duplicate
// delivery leaves exactly one row (ON CONFLICT DO NOTHING). The complete event
// JSON is stored in the payload column.
isolated function insertEvent(postgresql:Client db, OrderEvent event, json payload) returns error? {
    string payloadStr = payload.toJsonString();
    sql:ParameterizedQuery query = `
        INSERT INTO fulfillment_events
            (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
        VALUES
            (${event.eventId}, ${event.orderId}, ${event.occurredAt}::timestamptz,
             ${event.customerId}, ${event.totalAmount}, ${event.currency}, ${payloadStr}::jsonb)
        ON CONFLICT (event_id) DO NOTHING`;
    _ = check db->execute(query);
}

// Continuously polls a single topic and persists each record into the given
// database. The Kafka offset is committed only after the database write for the
// whole batch succeeds; database failures are retried indefinitely so no event
// is lost.
function consumeLoop(kafka:Consumer consumer, postgresql:Client db, string topic) {
    while true {
        kafka:BytesConsumerRecord[]|kafka:Error records = consumer->poll(1);
        if records is kafka:Error {
            log:printError("kafka poll failed", records, topic = topic);
            runtime:sleep(1);
            continue;
        }
        // Nothing to do for an empty poll; do not commit, so a topic with no
        // new records produces no offset activity.
        if records.length() == 0 {
            continue;
        }
        foreach kafka:BytesConsumerRecord rec in records {
            processRecord(db, topic, rec);
        }
        kafka:Error? commitResult = consumer->'commit();
        if commitResult is kafka:Error {
            log:printError("kafka offset commit failed", commitResult, topic = topic);
        }
    }
}

// Decodes, validates, and persists a single record, retrying database failures
// until they succeed. Structurally invalid records are logged and skipped so a
// poison message cannot block the partition.
isolated function processRecord(postgresql:Client db, string topic, kafka:BytesConsumerRecord rec) {
    string|error content = string:fromBytes(rec.value);
    if content !is string {
        log:printError("skipping record with undecodable bytes", content, topic = topic);
        return;
    }
    json|error parsed = content.fromJsonString();
    if parsed !is json {
        log:printError("skipping non-JSON record", topic = topic);
        return;
    }
    OrderEvent|error event = parsed.cloneWithType();
    if event !is OrderEvent {
        log:printError("skipping structurally invalid record", 'error = event, topic = topic);
        return;
    }
    error? validation = validateEvent(event);
    if validation is error {
        log:printError("skipping invalid record", validation, topic = topic);
        return;
    }
    // Retry the database write until it succeeds; do not drop the event.
    while true {
        error? result = insertEvent(db, event, parsed);
        if result is () {
            return;
        }
        log:printError("db insert failed, retrying", result, topic = topic, eventId = event.eventId);
        runtime:sleep(1);
    }
}
