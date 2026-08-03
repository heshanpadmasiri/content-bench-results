// Kafka producer used by the HTTP ingestion path.
//
// `acks = all` plus a synchronous `sendWithMetadata` call means every publish
// waits for the broker to acknowledge the record before the caller proceeds.

import ballerinax/kafka;

final kafka:Producer orderProducer = check new (KAFKA_BOOTSTRAP, {
    clientId: "order-ingestion-producer",
    acks: kafka:ACKS_ALL,
    enableIdempotence: true,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: KAFKA_AUTH
});

// Publishes the exact raw request bytes to `topic`, keyed by `eventId`, and
// waits for the broker acknowledgement. Returns an error if the record is not
// acknowledged.
isolated function publishOrder(string topic, string eventId, byte[] rawBody) returns error? {
    kafka:BytesProducerRecord producerRecord = {
        topic: topic,
        key: eventId.toBytes(),
        value: rawBody
    };
    _ = check orderProducer->sendWithMetadata(producerRecord);
}
