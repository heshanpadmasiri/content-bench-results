import ballerina/http;
import ballerinax/kafka;

// Response returned when an order event has been accepted and acknowledged.
type AcceptedBody record {|
    string status;
    string eventId;
|};

// Simple error envelope for rejected requests.
type ErrorBody record {|
    string status;
    string message;
|};

service / on new http:Listener(httpPort) {

    // Readiness probe. Returns 2xx only once Kafka, all three databases and all
    // three consumers have been confirmed ready during startup.
    isolated resource function get health() returns http:Ok|http:ServiceUnavailable {
        if isReady() {
            return <http:Ok>{body: {status: "ready"}};
        }
        return <http:ServiceUnavailable>{body: {status: "not ready"}};
    }

    // Ingest an order event. The specification requires the *exact* raw request
    // body to be published to Kafka. Ballerina's typed data binding reconstructs
    // (and thus reformats) JSON, so the raw bytes are read straight off the
    // request via `getBinaryPayload` and forwarded verbatim. `decodeEvent`
    // performs full structural, enum, numeric, constraint and RFC 3339
    // validation on those same bytes; any failure yields 400 with no publish.
    isolated resource function post orders(http:Request request)
            returns http:Accepted|http:BadRequest|http:ServiceUnavailable {
        byte[]|http:ClientError rawBytes = request.getBinaryPayload();
        if rawBytes is http:ClientError {
            ErrorBody body = {status: "rejected", message: "unable to read request body"};
            return <http:BadRequest>{body};
        }

        [OrderEvent, json]|error decoded = decodeEvent(rawBytes);
        if decoded is error {
            ErrorBody body = {status: "rejected", message: decoded.message()};
            return <http:BadRequest>{body};
        }
        [OrderEvent, json] [event, _] = decoded;

        string topic = topicFor(event.fulfillmentType);
        kafka:RecordMetadata|kafka:Error published = orderProducer->sendWithMetadata({
            topic: topic,
            key: event.eventId.toBytes(),
            value: rawBytes
        });
        if published is kafka:Error {
            ErrorBody body = {status: "unavailable", message: "failed to publish event"};
            return <http:ServiceUnavailable>{body};
        }

        AcceptedBody body = {status: "accepted", eventId: event.eventId};
        return <http:Accepted>{body};
    }
}
