import ballerinax/kafka;

// Producer waits for full acknowledgement (ACKS_ALL) before returning.
final kafka:Producer orderProducer = check new (kafkaBootstrap, {
    clientId: "order-ingestion-producer",
    acks: kafka:ACKS_ALL,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        mechanism: kafka:AUTH_SASL_PLAIN,
        username: kafkaUsername,
        password: kafkaPassword
    }
});

function topicFor(FulfillmentType fulfillmentType) returns string {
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

// Publish the exact raw request body, keyed by eventId, and block until acked.
function publishOrder(string topic, string eventKey, byte[] rawBody) returns error? {
    byte[] keyBytes = eventKey.toBytes();
    kafka:BytesProducerRecord producerRecord = {
        topic: topic,
        key: keyBytes,
        value: rawBody
    };
    check orderProducer->send(producerRecord);
    check orderProducer->'flush();
}
