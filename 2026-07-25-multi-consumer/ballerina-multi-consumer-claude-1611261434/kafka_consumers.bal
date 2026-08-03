import ballerina/log;
import ballerinax/kafka;
import ballerinax/postgresql;

// Shared consumer configuration: one topic each, common group, SASL, manual commit.
function consumerConfig(string topic) returns kafka:ConsumerConfiguration {
    return {
        groupId: kafkaConsumerGroup,
        topics: [topic],
        offsetReset: kafka:OFFSET_RESET_EARLIEST,
        pollingInterval: 1,
        autoCommit: false,
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
        auth: {
            mechanism: kafka:AUTH_SASL_PLAIN,
            username: kafkaUsername,
            password: kafkaPassword
        }
    };
}

listener kafka:Listener shipmentListener = new (kafkaBootstrap, consumerConfig(shipmentTopic));
listener kafka:Listener pickupListener = new (kafkaBootstrap, consumerConfig(pickupTopic));
listener kafka:Listener digitalListener = new (kafkaBootstrap, consumerConfig(digitalTopic));

service on shipmentListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return processRecords(shipmentDb, caller, records);
    }
}

service on pickupListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return processRecords(pickupDb, caller, records);
    }
}

service on digitalListener {
    remote function onConsumerRecord(kafka:Caller caller, kafka:BytesConsumerRecord[] records)
            returns error? {
        return processRecords(digitalDb, caller, records);
    }
}

// Decode, validate and durably persist each record, then commit the batch.
function processRecords(postgresql:Client dbClient, kafka:Caller caller,
        kafka:BytesConsumerRecord[] records) returns error? {
    foreach kafka:BytesConsumerRecord consumerRecord in records {
        byte[] valueBytes = consumerRecord.value;
        OrderEvent|error event = parseAndValidate(valueBytes);
        if event is error {
            log:printError("skipping invalid record", 'error = event);
            continue;
        }
        check insertWithRetry(dbClient, event, valueBytes);
    }
    check caller->'commit();
}
