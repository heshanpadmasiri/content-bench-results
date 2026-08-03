// Kafka consumers — one per fulfillment topic.
//
// All three share the supplied consumer group and SASL credentials and start
// concurrently with the runtime. Auto-commit is disabled: each batch is
// persisted first and the offset is committed only after every record in it has
// been written, so a crash mid-batch simply replays (idempotently) on restart.

import ballerina/lang.runtime;
import ballerina/log;
import ballerinax/kafka;
import ballerinax/postgresql;

const decimal POLLING_INTERVAL = 1;
const int MAX_DB_ATTEMPTS = 30;
const decimal RETRY_BASE_DELAY = 0.5;
const decimal RETRY_MAX_DELAY = 5;

// Builds a consumer configuration for a single topic.
isolated function consumerConfig(string topic) returns kafka:ConsumerConfiguration => {
    groupId: CONSUMER_GROUP,
    topics: [topic],
    autoCommit: false,
    offsetReset: kafka:OFFSET_RESET_EARLIEST,
    pollingInterval: POLLING_INTERVAL,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: KAFKA_AUTH
};

listener kafka:Listener shipmentConsumer = new (KAFKA_BOOTSTRAP, consumerConfig(TOPIC_SHIPMENT));
listener kafka:Listener pickupConsumer = new (KAFKA_BOOTSTRAP, consumerConfig(TOPIC_PICKUP));
listener kafka:Listener digitalConsumer = new (KAFKA_BOOTSTRAP, consumerConfig(TOPIC_DIGITAL));

service on shipmentConsumer {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        return handleBatch(caller, records, shipmentDb, TOPIC_SHIPMENT);
    }
}

service on pickupConsumer {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        return handleBatch(caller, records, pickupDb, TOPIC_PICKUP);
    }
}

service on digitalConsumer {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        return handleBatch(caller, records, digitalDb, TOPIC_DIGITAL);
    }
}

// Processes one poll batch, then commits. If any record cannot be persisted the
// function returns without committing so the whole batch is redelivered; the
// idempotent insert makes reprocessing already-stored records harmless.
isolated function handleBatch(kafka:Caller caller, kafka:BytesConsumerRecord[] records,
        postgresql:Client db, string topic) returns error? {
    foreach kafka:BytesConsumerRecord kafkaRecord in records {
        string|error text = string:fromBytes(kafkaRecord.value);
        if text is error {
            log:printError("skipping record with non-UTF-8 payload", topic = topic);
            continue;
        }

        OrderEvent|ValidationError event = parseAndValidate(text);
        if event is ValidationError {
            // A record that can never be valid would otherwise block the
            // partition forever, so it is logged and skipped.
            log:printError("skipping invalid record", 'error = event, topic = topic);
            continue;
        }

        check persistWithRetry(db, event, topic);
    }

    kafka:Error? committed = caller->commit();
    if committed is kafka:Error {
        // Not committing means the batch replays; that is safe and preferable to
        // dropping the offset silently.
        log:printError("failed to commit offsets", 'error = committed, topic = topic);
        return committed;
    }
}

// Inserts an event, retrying transient database failures with capped backoff.
// Returns an error only after the retry budget is exhausted, leaving the offset
// uncommitted so the event is not lost.
isolated function persistWithRetry(postgresql:Client db, OrderEvent event, string topic) returns error? {
    int attempt = 0;
    while true {
        attempt += 1;
        error? result = insertEvent(db, event);
        if result is () {
            return;
        }
        if attempt >= MAX_DB_ATTEMPTS {
            log:printError("giving up on record after repeated database failures",
                    'error = result, topic = topic, eventId = event.eventId, attempts = attempt);
            return result;
        }
        log:printError("database insert failed; retrying", 'error = result,
                topic = topic, eventId = event.eventId, attempt = attempt);
        decimal delay = RETRY_BASE_DELAY * attempt;
        runtime:sleep(delay > RETRY_MAX_DELAY ? RETRY_MAX_DELAY : delay);
    }
}
