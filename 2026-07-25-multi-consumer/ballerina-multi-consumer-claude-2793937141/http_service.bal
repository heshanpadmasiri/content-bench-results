import ballerina/http;

listener http:Listener orderListener = new (servicePort);

service / on orderListener {

    // Ready only when all three databases respond. Reaching this resource at
    // all implies the Kafka producer and the three consumer listeners started
    // successfully during module init, otherwise the app would not be serving.
    resource function get health() returns http:Ok|http:ServiceUnavailable {
        error? shipmentReady = pingDb(shipmentDb);
        error? pickupReady = pingDb(pickupDb);
        error? digitalReady = pingDb(digitalDb);
        boolean kafkaReady = producerReady();
        if shipmentReady is error || pickupReady is error || digitalReady is error || !kafkaReady {
            return <http:ServiceUnavailable>{body: {status: "unavailable"}};
        }
        return <http:Ok>{body: {status: "ok"}};
    }

    resource function post orders(http:Request request) returns http:Response {
        http:Response response = new;

        byte[]|error binaryPayload = request.getBinaryPayload();
        if binaryPayload is error {
            return badRequest(response, "request body must be present");
        }
        string|error rawText = string:fromBytes(binaryPayload);
        if rawText is error {
            return badRequest(response, "request body must be UTF-8 text");
        }
        OrderEvent|error event = parseAndValidate(rawText);
        if event is error {
            return badRequest(response, event.message());
        }

        string fulfillmentType = event.fulfillmentType;
        string topic = selectTopic(fulfillmentType);
        string eventId = event.eventId;
        error? published = publishEvent(topic, eventId, binaryPayload);
        if published is error {
            response.statusCode = http:STATUS_SERVICE_UNAVAILABLE;
            ErrorResponse errorBody = {'error: "kafka acknowledgement failed"};
            response.setJsonPayload(errorBody);
            return response;
        }

        response.statusCode = http:STATUS_ACCEPTED;
        AcceptedResponse accepted = {status: "accepted", eventId: eventId};
        response.setJsonPayload(accepted);
        return response;
    }
}

function badRequest(http:Response response, string message) returns http:Response {
    response.statusCode = http:STATUS_BAD_REQUEST;
    ErrorResponse errorBody = {'error: message};
    response.setJsonPayload(errorBody);
    return response;
}

function selectTopic(string fulfillmentType) returns string {
    if fulfillmentType == typeShipment {
        return shipmentTopic;
    }
    if fulfillmentType == typeStorePickup {
        return pickupTopic;
    }
    return digitalTopic;
}
