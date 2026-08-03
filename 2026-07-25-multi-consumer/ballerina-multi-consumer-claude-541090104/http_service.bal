// HTTP ingestion service.
//
//   GET  /health  -> 200 once Kafka, all databases, and consumers are ready
//   POST /orders  -> validates, publishes to Kafka, returns 202 on success

import ballerina/http;
import ballerina/log;

listener http:Listener orderListener = new (HTTP_PORT);

service / on orderListener {

    // Readiness probe. All connections (producer, three databases) are opened at
    // module init and the consumers start with the runtime, so reaching this
    // point already implies readiness; a live database ping confirms it.
    resource function get health() returns http:Ok|http:ServiceUnavailable {
        error? ping = pingDatabases();
        if ping is error {
            log:printError("health check failed: database not reachable", 'error = ping);
            return <http:ServiceUnavailable>{body: {status: "unavailable"}};
        }
        return <http:Ok>{body: {status: "ready"}};
    }

    // Ingests an order event: validate, publish the exact raw body to the topic
    // selected by `fulfillmentType`, then acknowledge.
    resource function post orders(http:Request request) returns http:Response {
        byte[]|error rawBody = request.getBinaryPayload();
        if rawBody is error {
            return badRequest("unable to read request body");
        }

        string|error bodyText = string:fromBytes(rawBody);
        if bodyText is error {
            return badRequest("request body is not valid UTF-8");
        }

        OrderEvent|ValidationError event = parseAndValidate(bodyText);
        if event is ValidationError {
            return badRequest(event.message());
        }

        string? topic = topicFor(event.fulfillmentType);
        if topic is () {
            // Unreachable: validation already restricted fulfillmentType.
            return badRequest("unknown fulfillmentType");
        }

        error? published = publishOrder(topic, event.eventId, rawBody);
        if published is error {
            log:printError("failed to publish order to Kafka", 'error = published,
                    eventId = event.eventId, topic = topic);
            http:Response unavailable = new;
            unavailable.statusCode = http:STATUS_SERVICE_UNAVAILABLE;
            unavailable.setJsonPayload({status: "unavailable", eventId: event.eventId});
            return unavailable;
        }

        http:Response accepted = new;
        accepted.statusCode = http:STATUS_ACCEPTED;
        accepted.setJsonPayload({status: "accepted", eventId: event.eventId});
        return accepted;
    }
}

// Builds a 400 response carrying the validation reason.
isolated function badRequest(string reason) returns http:Response {
    http:Response response = new;
    response.statusCode = http:STATUS_BAD_REQUEST;
    response.setJsonPayload({status: "rejected", reason: reason});
    return response;
}
