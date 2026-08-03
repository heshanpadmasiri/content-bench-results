import ballerina/lang.runtime;
import ballerina/log;
import ballerinax/kafka;
import ballerinax/postgresql;

final kafka:AuthenticationConfiguration kafkaAuth = {
    mechanism: kafka:AUTH_SASL_PLAIN,
    username: kafkaUsername,
    password: kafkaPassword
};

// acks = ACKS_ALL makes send + flush wait for broker acknowledgement.
final kafka:Producer orderProducer = check new (kafkaBootstrap,
    acks = kafka:ACKS_ALL,
    securityProtocol = kafka:PROTOCOL_SASL_PLAINTEXT,
    auth = kafkaAuth
);

function producerReady() returns boolean {
    return true;
}

// Publish the exact raw request body to the selected topic, keyed by eventId,
// and block until the broker acknowledges. Returns an error if it cannot.
function publishEvent(string topic, string eventKey, byte[] rawValue) returns error? {
    kafka:BytesProducerRecord producerRecord = {
        topic: topic,
        key: eventKey,
        value: rawValue
    };
    check orderProducer->send(producerRecord);
    check orderProducer->'flush();
    return;
}

listener kafka:Listener shipmentListener = new (kafkaBootstrap,
    groupId = kafkaGroupId,
    topics = [shipmentTopic],
    offsetReset = kafka:OFFSET_RESET_EARLIEST,
    autoCommit = false,
    pollingInterval = 1,
    securityProtocol = kafka:PROTOCOL_SASL_PLAINTEXT,
    auth = kafkaAuth
);

listener kafka:Listener pickupListener = new (kafkaBootstrap,
    groupId = kafkaGroupId,
    topics = [pickupTopic],
    offsetReset = kafka:OFFSET_RESET_EARLIEST,
    autoCommit = false,
    pollingInterval = 1,
    securityProtocol = kafka:PROTOCOL_SASL_PLAINTEXT,
    auth = kafkaAuth
);

listener kafka:Listener digitalListener = new (kafkaBootstrap,
    groupId = kafkaGroupId,
    topics = [digitalTopic],
    offsetReset = kafka:OFFSET_RESET_EARLIEST,
    autoCommit = false,
    pollingInterval = 1,
    securityProtocol = kafka:PROTOCOL_SASL_PLAINTEXT,
    auth = kafkaAuth
);

service on shipmentListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        check handleRecords(records, shipmentDb, caller);
    }
}

service on pickupListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        check handleRecords(records, pickupDb, caller);
    }
}

service on digitalListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records) returns error? {
        check handleRecords(records, digitalDb, caller);
    }
}

// Insert every record into its route's database, then commit the batch offset.
// Invalid records are logged and skipped; valid ones are inserted with retry so
// a transient database failure never loses the event. Commit happens only after
// all inserts succeed.
function handleRecords(kafka:BytesConsumerRecord[] records, postgresql:Client dbClient, kafka:Caller caller) returns error? {
    foreach kafka:BytesConsumerRecord kafkaRecord in records {
        byte[] valueBytes = kafkaRecord.value;
        string|error rawText = string:fromBytes(valueBytes);
        if rawText is error {
            log:printError("skipping record with non-UTF-8 payload");
            continue;
        }
        string rawBody = rawText;
        OrderEvent|error parsedEvent = parseAndValidate(rawBody);
        if parsedEvent is error {
            log:printError("skipping invalid event", 'error = parsedEvent);
            continue;
        }
        OrderEvent validEvent = parsedEvent;
        check insertWithRetry(dbClient, validEvent, rawBody);
    }
    check caller->'commit();
    return;
}

function insertWithRetry(postgresql:Client dbClient, OrderEvent event, string rawBody) returns error? {
    int attempt = 0;
    while true {
        error? insertResult = insertEvent(dbClient, event, rawBody);
        if insertResult is () {
            return;
        }
        attempt += 1;
        string eventId = event.eventId;
        log:printError("database insert failed, retrying", eventId = eventId, attempt = attempt, 'error = insertResult);
        if attempt >= 50 {
            return insertResult;
        }
        decimal delaySeconds = attempt < 10 ? <decimal>attempt * 0.5d : 5.0d;
        runtime:sleep(delaySeconds);
    }
}
