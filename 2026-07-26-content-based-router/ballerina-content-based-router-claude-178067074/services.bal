import ballerina/http;

service / on new http:Listener(routerPort) {

    // Readiness probe.
    resource function get health() returns http:Ok {
        return {body: {status: "ok"}};
    }

    // Content-Based Router. Validates the body against the input schema and
    // forwards matching requests to the backend selected by messageType,
    // relaying the backend response verbatim.
    resource function post messages(http:Request request) returns http:Response|http:BadRequest {
        byte[]|error rawBody = request.getBinaryPayload();
        if rawBody is error {
            return <http:BadRequest>{body: {'error: "invalid request body"}};
        }

        string|error route = classify(rawBody);
        if route is error {
            return <http:BadRequest>{body: {'error: "request does not satisfy the schema"}};
        }

        BackendTarget target = route == "order" ? orderTarget : invoiceTarget;
        http:Response|error relayed = forwardRaw(target, "POST", request.rawPath, request, rawBody);
        if relayed is error {
            http:Response failure = new;
            failure.statusCode = http:STATUS_BAD_GATEWAY;
            failure.setJsonPayload({'error: "backend request failed"});
            return failure;
        }
        return relayed;
    }
}
