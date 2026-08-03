// Kafka consumers. One consumer per topic runs concurrently, each persisting
// events into its route's database. Offsets are committed manually, only after
// the database write succeeds, and database failures are retried indefinitely
// so no event is ever lost.

import ballerina/lang.runtime;
import ballerina/log;
import ballerina/sql;
import ballerinax/kafka;
import ballerinax/postgresql;

// Seconds to wait between database retry attempts.
const decimal DB_RETRY_BACKOFF = 1;

// Seconds to block waiting for records on each poll.
const decimal POLL_TIMEOUT = 1;

// Create a consumer subscribed to the route's topic and start its poll loop on
// a dedicated strand.
isolated function startConsumer(Route route) returns error? {
    kafka:Consumer consumer = check new (KAFKA_BOOTSTRAP, {
        groupId: KAFKA_GROUP_ID,
        topics: [route.topic],
        offsetReset: kafka:OFFSET_RESET_EARLIEST,
        autoCommit: false,
        auth: KAFKA_AUTH,
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT
    });
    postgresql:Client db = dbFor(route.database);
    _ = start consumeLoop(consumer, db, route.topic);
    log:printInfo("consumer started", topic = route.topic, database = route.database);
}

// Continuously poll, persist, and commit for a single topic.
isolated function consumeLoop(kafka:Consumer consumer, postgresql:Client db, string topic) {
    while true {
        kafka:BytesConsumerRecord[]|kafka:Error records = consumer->poll(POLL_TIMEOUT);
        if records is kafka:Error {
            log:printError("poll failed", records, topic = topic);
            runtime:sleep(DB_RETRY_BACKOFF);
            continue;
        }
        if records.length() == 0 {
            continue;
        }

        // Persist every record before advancing the committed offset. Each
        // record blocks until it is durably stored (or discarded as invalid),
        // so the consumer position never moves past unpersisted data.
        foreach kafka:BytesConsumerRecord rec in records {
            persistRecord(rec, db, topic);
        }

        kafka:Error? commitResult = consumer->'commit();
        if commitResult is kafka:Error {
            // The rows are already stored; a redelivery is handled idempotently
            // by the ON CONFLICT clause, so a failed commit is safe to log.
            log:printError("offset commit failed", commitResult, topic = topic);
        }
    }
}

// Decode, validate, and durably store a single record. Database failures are
// retried until they succeed. Records that cannot be decoded/validated are
// logged and skipped so a poison message cannot stall the topic.
isolated function persistRecord(kafka:BytesConsumerRecord rec, postgresql:Client db, string topic) {
    string|error rawBody = string:fromBytes(rec.value);
    if rawBody is error {
        log:printError("skipping record with non-UTF-8 payload", rawBody, topic = topic);
        return;
    }
    OrderEvent|error event = parseAndValidate(rawBody);
    if event is error {
        log:printError("skipping invalid event", event, topic = topic);
        return;
    }

    while true {
        sql:Error? result = insertEvent(db, event, rawBody);
        if result is () {
            return;
        }
        log:printError("database insert failed, retrying", result, topic = topic, eventId = event.eventId);
        runtime:sleep(DB_RETRY_BACKOFF);
    }
}

// Insert one event idempotently. event_id is the primary key, so a duplicate
// delivery leaves exactly one row. The full raw event is stored in payload.
isolated function insertEvent(postgresql:Client db, OrderEvent event, string rawBody) returns sql:Error? {
    sql:ParameterizedQuery insertQuery = `INSERT INTO fulfillment_events
        (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
        VALUES (${event.eventId}, ${event.orderId}, ${event.occurredAt}::timestamptz,
                ${event.customerId}, ${event.totalAmount}, ${event.currency}, ${rawBody}::jsonb)
        ON CONFLICT (event_id) DO NOTHING`;
    _ = check db->execute(insertQuery);
}
