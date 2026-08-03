import ballerina/http;
import ballerinax/kafka;

service / on new http:Listener(httpPort) {

    // Readiness probe: 200 only once the producer, all three databases, and all
    // three consumers are initialized and ready.
    resource function get health() returns http:Ok|http:ServiceUnavailable {
        if isReady() {
            return <http:Ok>{body: {status: "ok"}};
        }
        return <http:ServiceUnavailable>{body: {status: "starting"}};
    }

    // Ingests an order event. The raw request body is bound as bytes so that it
    // can be published to Kafka byte-for-byte. The event is validated here (JSON
    // shape, field types/enum, field constraints, and RFC 3339 timestamp); any
    // violation returns HTTP 400 and nothing is published. On success the exact
    // raw body is published to the topic selected by fulfillmentType, keyed by
    // eventId, and only a broker acknowledgement yields HTTP 202.
    resource function post orders(http:Request request)
            returns http:Accepted|http:BadRequest|http:ServiceUnavailable {

        // Read the untouched body bytes (no JSON round-trip) so the exact bytes
        // received can be republished to Kafka.
        byte[]|error rawBody = request.getBinaryPayload();
        if rawBody is error {
            return <http:BadRequest>{body: {'error: "unable to read request body"}};
        }

        OrderEvent|error event = decodeAndValidate(rawBody);
        if event is error {
            return <http:BadRequest>{body: {'error: event.message()}};
        }

        Route route = routeFor(event.fulfillmentType);

        // Publish the exact raw request body, keyed by eventId, and wait for ack.
        kafka:RecordMetadata|kafka:Error published = producer->sendWithMetadata({
            topic: route.topic,
            key: event.eventId,
            value: rawBody
        });
        if published is kafka:Error {
            return <http:ServiceUnavailable>{body: {'error: "failed to publish event"}};
        }

        AcceptedResponse body = {status: "accepted", eventId: event.eventId};
        return <http:Accepted>{body};
    }
}
