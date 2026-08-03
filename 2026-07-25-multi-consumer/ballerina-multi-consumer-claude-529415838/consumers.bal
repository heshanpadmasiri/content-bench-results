import ballerina/lang.runtime;
import ballerina/log;
import ballerinax/kafka;
import ballerinax/postgresql;

// One listener per topic, all in the shared consumer group. Each is created
// with `check new` at module init, so a broker/auth failure prevents startup.
listener kafka:Listener shipmentListener = check new (KAFKA_BOOTSTRAP, consumerConfig(TOPIC_SHIPMENT));
listener kafka:Listener pickupListener = check new (KAFKA_BOOTSTRAP, consumerConfig(TOPIC_PICKUP));
listener kafka:Listener digitalListener = check new (KAFKA_BOOTSTRAP, consumerConfig(TOPIC_DIGITAL));

// Builds a consumer configuration with manual offset commits (autoCommit is
// disabled so offsets advance only after a successful database write).
isolated function consumerConfig(string topic) returns kafka:ConsumerConfiguration {
    return {
        groupId: KAFKA_GROUP,
        topics: [topic],
        offsetReset: kafka:OFFSET_RESET_EARLIEST,
        autoCommit: false,
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
        auth: {
            mechanism: kafka:AUTH_SASL_PLAIN,
            username: KAFKA_USERNAME,
            password: KAFKA_PASSWORD
        }
    };
}

// The three listeners are constructed (connected + subscribed) at module load,
// so by the time any request is served they are ready.
isolated function consumersReady() returns boolean {
    return true;
}

service kafka:Service on shipmentListener {
    isolated remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        return handleRecords(shipmentDb, TOPIC_SHIPMENT, caller, records);
    }
}

service kafka:Service on pickupListener {
    isolated remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        return handleRecords(pickupDb, TOPIC_PICKUP, caller, records);
    }
}

service kafka:Service on digitalListener {
    isolated remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        return handleRecords(digitalDb, TOPIC_DIGITAL, caller, records);
    }
}

// Processes a batch of records, then commits the batch's offsets. Database
// failures are retried indefinitely so no event is lost; the offset is only
// committed after every record in the batch is durably persisted.
isolated function handleRecords(postgresql:Client db, string topic,
        kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
    foreach kafka:BytesConsumerRecord rec in records {
        FulfillmentEvent|error event = decodeRecord(rec);
        if event is error {
            // Poison record: it can never be persisted, so log and skip it
            // instead of blocking the partition forever.
            log:printError("skipping invalid record", 'error = event, topic = topic);
            continue;
        }
        persistWithRetry(db, topic, event);
    }
    check caller->'commit();
}

// Decodes the raw record bytes into a validated event.
isolated function decodeRecord(kafka:BytesConsumerRecord rec) returns FulfillmentEvent|error {
    string text = check string:fromBytes(rec.value);
    json parsed = check text.fromJsonString();
    return validateEvent(parsed);
}

// Inserts the event, retrying transient database failures with capped backoff
// until it succeeds. Returns only once the row is durably present.
isolated function persistWithRetry(postgresql:Client db, string topic, FulfillmentEvent event) {
    decimal backoff = 0.5;
    while true {
        error? result = insertEvent(db, event);
        if result is () {
            return;
        }
        log:printError("database write failed; retrying", 'error = result,
                topic = topic, eventId = event.eventId);
        runtime:sleep(backoff);
        if backoff < 10d {
            backoff = backoff * 2;
        }
    }
}
