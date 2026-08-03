// HTTP ingestion service. Exposes /health for readiness checks and /orders for
// publishing validated order events to Kafka.

import ballerina/http;
import ballerina/log;
import ballerinax/kafka;

service / on new http:Listener(HTTP_PORT) {

    // Readiness probe. Returns 200 only once Kafka, all databases, and all
    // consumers are ready; 503 otherwise.
    resource function get health() returns http:Ok|http:ServiceUnavailable {
        if isReady() {
            return <http:Ok>{body: {status: "ready"}};
        }
        return <http:ServiceUnavailable>{body: {status: "not_ready"}};
    }

    // Ingest an order event. Validates the body, publishes the exact raw body to
    // the topic selected by fulfillmentType keyed by eventId, waits for the
    // broker acknowledgement, then returns 202.
    resource function post orders(http:Request request)
            returns http:Accepted|http:BadRequest|http:ServiceUnavailable {

        // Read the exact raw bytes so whitespace and member order are preserved
        // on the published record.
        byte[]|error rawBytes = request.getBinaryPayload();
        if rawBytes is error {
            return badRequest("unable to read request body");
        }
        string|error rawBody = string:fromBytes(rawBytes);
        if rawBody is error {
            return badRequest("request body must be UTF-8 text");
        }

        OrderEvent|error event = parseAndValidate(rawBody);
        if event is error {
            return badRequest(event.message());
        }

        string? topic = topicFor(event.fulfillmentType);
        if topic is () {
            // Unreachable: validation already rejects unknown types.
            return badRequest("unsupported fulfillmentType");
        }

        // Publish the raw body and block until the broker acknowledges it.
        kafka:BytesProducerRecord producerRecord = {
            topic: topic,
            key: event.eventId.toBytes(),
            value: rawBytes
        };
        kafka:RecordMetadata|kafka:Error published = kafkaProducer->sendWithMetadata(producerRecord);
        if published is kafka:Error {
            log:printError("failed to publish to Kafka", published, topic = topic, eventId = event.eventId);
            return <http:ServiceUnavailable>{body: {status: "unavailable", message: "failed to publish event"}};
        }

        return <http:Accepted>{body: {status: "accepted", eventId: event.eventId}};
    }
}

isolated function badRequest(string message) returns http:BadRequest {
    return {body: {status: "rejected", message: message}};
}
