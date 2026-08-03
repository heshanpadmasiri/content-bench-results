import ballerinax/kafka;

final kafka:Producer orderProducer = check new (KAFKA_BOOTSTRAP_SERVER, {
    acks: kafka:ACKS_ALL,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        mechanism: kafka:AUTH_SASL_PLAIN,
        username: KAFKA_SASL_USERNAME,
        password: KAFKA_SASL_PASSWORD
    }
});

// Maps a validated fulfillmentType to its Kafka topic.
function selectTopic(string fulfillmentType) returns string {
    if fulfillmentType == FULFILLMENT_STORE_PICKUP {
        return PICKUP_TOPIC;
    }
    if fulfillmentType == FULFILLMENT_DIGITAL {
        return DIGITAL_TOPIC;
    }
    return SHIPMENT_TOPIC;
}

// Publishes the exact raw body and blocks until the broker acknowledges it.
function publishRecord(string topic, string key, byte[] value) returns error? {
    check orderProducer->send({topic: topic, key: key, value: value});
    check orderProducer->'flush();
}
