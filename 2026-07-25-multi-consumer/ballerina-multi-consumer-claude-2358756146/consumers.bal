import ballerinax/kafka;
import ballerinax/postgresql;
import ballerina/lang.runtime;
import ballerina/log;

listener kafka:Listener shipmentListener = new (KAFKA_BOOTSTRAP_SERVER, consumerConfig(SHIPMENT_TOPIC));
listener kafka:Listener pickupListener = new (KAFKA_BOOTSTRAP_SERVER, consumerConfig(PICKUP_TOPIC));
listener kafka:Listener digitalListener = new (KAFKA_BOOTSTRAP_SERVER, consumerConfig(DIGITAL_TOPIC));

final boolean consumersReady = true;

function consumerConfig(string topic) returns kafka:ConsumerConfiguration {
    kafka:ConsumerConfiguration config = {
        groupId: KAFKA_CONSUMER_GROUP,
        topics: [topic],
        offsetReset: kafka:OFFSET_RESET_EARLIEST,
        autoCommit: false,
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
        auth: {
            mechanism: kafka:AUTH_SASL_PLAIN,
            username: KAFKA_SASL_USERNAME,
            password: KAFKA_SASL_PASSWORD
        }
    };
    return config;
}

service kafka:Service on shipmentListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return processRecords(shipmentDb, caller, records);
    }
}

service kafka:Service on pickupListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return processRecords(pickupDb, caller, records);
    }
}

service kafka:Service on digitalListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return processRecords(digitalDb, caller, records);
    }
}

// Persists each record, then commits the batch offset. On a database failure the
// offset is not committed, so the event is redelivered rather than lost.
function processRecords(postgresql:Client dbClient, kafka:Caller caller,
        kafka:BytesConsumerRecord[] records) returns error? {
    foreach kafka:BytesConsumerRecord kafkaRecord in records {
        byte[] valueBytes = kafkaRecord.value;
        string|error bodyText = string:fromBytes(valueBytes);
        if bodyText is error {
            log:printError("skipping record with non-UTF-8 value");
            continue;
        }
        json|error payload = bodyText.fromJsonString();
        if payload is error {
            log:printError("skipping record with invalid JSON");
            continue;
        }
        OrderEvent|error event = validateEvent(payload);
        if event is error {
            log:printError("skipping invalid event", reason = event.message());
            continue;
        }
        OrderEvent validEvent = event;
        string rawPayload = bodyText;
        check insertWithRetry(dbClient, validEvent, rawPayload);
    }
    check caller->commit();
}

// Retries transient database failures so an event is never dropped.
function insertWithRetry(postgresql:Client dbClient, OrderEvent event, string rawPayload)
        returns error? {
    int attempt = 0;
    while true {
        error? result = insertEvent(dbClient, event, rawPayload);
        if result is () {
            return;
        }
        attempt += 1;
        if attempt >= 10 {
            return result;
        }
        log:printWarn("database insert failed, retrying", attempt = attempt,
                eventId = event.eventId);
        decimal backoff = attempt < 5 ? <decimal>attempt : 5d;
        runtime:sleep(backoff);
    }
}
