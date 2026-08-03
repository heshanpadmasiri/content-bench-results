import ballerina/http;
import ballerina/log;
import ballerinax/kafka;
import ballerinax/postgresql;

// ---------------------------------------------------------------------------
// Shared infrastructure clients. Each is created with `check` at module init,
// so the module fails to start (and health never turns green) unless every
// connection is established.
// ---------------------------------------------------------------------------

final kafka:Producer producer = check new (KAFKA_BOOTSTRAP, {
    acks: kafka:ACKS_ALL,
    enableIdempotence: true,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        mechanism: kafka:AUTH_SASL_PLAIN,
        username: KAFKA_USERNAME,
        password: KAFKA_PASSWORD
    }
});

final postgresql:Client shipmentDb = check openDb(DB_SHIPMENT);
final postgresql:Client pickupDb = check openDb(DB_PICKUP);
final postgresql:Client digitalDb = check openDb(DB_DIGITAL);

// Readiness flag flipped once every dependency has been verified.
isolated boolean ready = false;

isolated function markReady() {
    lock {
        ready = true;
    }
}

isolated function isReady() returns boolean {
    lock {
        return ready;
    }
}

// Runs after all module-level clients and listeners are wired. Verifies the
// database connections before declaring the service ready.
function init() returns error? {
    check pingDb(shipmentDb);
    check pingDb(pickupDb);
    check pingDb(digitalDb);
    markReady();
    log:printInfo("multi-consumer order fulfillment service ready");
}

// Maps a fulfillment type to its Kafka topic.
isolated function topicFor(string fulfillmentType) returns string {
    match fulfillmentType {
        FT_SHIPMENT => {
            return TOPIC_SHIPMENT;
        }
        FT_PICKUP => {
            return TOPIC_PICKUP;
        }
        _ => {
            return TOPIC_DIGITAL;
        }
    }
}

// ---------------------------------------------------------------------------
// HTTP ingestion service.
// ---------------------------------------------------------------------------

service / on new http:Listener(HTTP_PORT) {

    // Readiness probe: 2xx only once Kafka, all databases, and the consumers
    // are ready.
    isolated resource function get health() returns http:Ok|http:ServiceUnavailable {
        if isReady() && consumersReady() {
            http:Ok ok = {body: {status: "ok"}};
            return ok;
        }
        http:ServiceUnavailable unavailable = {body: {status: "starting"}};
        return unavailable;
    }

    // Accepts an order event, validates it, and publishes the exact raw body to
    // the topic selected by `fulfillmentType`.
    isolated resource function post orders(http:Request req) returns http:Response {
        http:Response resp = new;

        byte[]|error rawBody = req.getBinaryPayload();
        if rawBody is error {
            return badRequest(resp, "unable to read request body");
        }

        string|error bodyText = string:fromBytes(rawBody);
        if bodyText is error {
            return badRequest(resp, "request body is not valid UTF-8");
        }

        json|error parsed = bodyText.fromJsonString();
        if parsed is error {
            return badRequest(resp, "request body is not valid JSON");
        }

        FulfillmentEvent|error event = validateEvent(parsed);
        if event is error {
            return badRequest(resp, event.message());
        }

        string topic = topicFor(event.fulfillmentType);
        kafka:BytesProducerRecord kafkaRecord = {
            topic: topic,
            key: event.eventId.toBytes(),
            value: rawBody
        };

        kafka:Error? sent = producer->send(kafkaRecord);
        if sent is kafka:Error {
            log:printError("failed to publish order event", 'error = sent, eventId = event.eventId);
            resp.statusCode = http:STATUS_SERVICE_UNAVAILABLE;
            resp.setJsonPayload({status: "unavailable", eventId: event.eventId});
            return resp;
        }
        kafka:Error? flushed = producer->'flush();
        if flushed is kafka:Error {
            log:printError("failed to flush order event", 'error = flushed, eventId = event.eventId);
            resp.statusCode = http:STATUS_SERVICE_UNAVAILABLE;
            resp.setJsonPayload({status: "unavailable", eventId: event.eventId});
            return resp;
        }

        resp.statusCode = http:STATUS_ACCEPTED;
        resp.setJsonPayload({status: "accepted", eventId: event.eventId});
        return resp;
    }
}

isolated function badRequest(http:Response resp, string message) returns http:Response {
    resp.statusCode = http:STATUS_BAD_REQUEST;
    resp.setJsonPayload({status: "rejected", message: message});
    return resp;
}
