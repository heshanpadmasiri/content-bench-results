import ballerina/http;
import ballerina/log;

// Verify database connectivity, then flip the readiness flag. Kafka listeners
// and the HTTP listener only start after this init succeeds.
function init() returns error? {
    check checkDatabases();
    markReady();
    log:printInfo("service ready", httpPort = httpPort);
}

service / on new http:Listener(httpPort) {

    resource function get health() returns http:Ok|http:ServiceUnavailable {
        if isReady() {
            return http:OK;
        }
        return http:SERVICE_UNAVAILABLE;
    }

    resource function post orders(http:Request request) returns http:Response {
        http:Response response = new;

        byte[]|error rawBody = request.getBinaryPayload();
        if rawBody is error {
            response.statusCode = http:STATUS_BAD_REQUEST;
            return response;
        }

        OrderEvent|error event = parseAndValidate(rawBody);
        if event is error {
            response.statusCode = http:STATUS_BAD_REQUEST;
            return response;
        }

        string eventId = event.eventId;
        FulfillmentType fulfillmentType = event.fulfillmentType;
        string topic = topicFor(fulfillmentType);

        error? published = publishOrder(topic, eventId, rawBody);
        if published is error {
            log:printError("kafka publish failed", 'error = published, eventId = eventId);
            response.statusCode = http:STATUS_SERVICE_UNAVAILABLE;
            return response;
        }

        AcceptedResponse accepted = {status: "accepted", eventId: eventId};
        response.statusCode = http:STATUS_ACCEPTED;
        response.setJsonPayload(accepted.toJson());
        return response;
    }
}
