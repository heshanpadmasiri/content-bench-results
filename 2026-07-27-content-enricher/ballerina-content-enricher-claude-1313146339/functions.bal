import ballerina/http;

// Builds a simple http:Response with the given status code and an
// optional JSON body.
isolated function buildResponse(int statusCode, json? body = ()) returns http:Response {
    http:Response res = new;
    res.statusCode = statusCode;
    if body !is () {
        res.setJsonPayload(body);
    }
    return res;
}

// Relays a downstream response by copying its status code, body and
// content type onto a fresh response.
isolated function relayResponse(http:Response downstream) returns http:Response {
    http:Response res = new;
    res.statusCode = downstream.statusCode;

    byte[]|http:ClientError payload = downstream.getBinaryPayload();
    if payload is byte[] {
        res.setBinaryPayload(payload);
    }

    string contentType = downstream.getContentType();
    if contentType.length() > 0 {
        error? headerResult = res.setContentType(contentType);
        if headerResult is error {
            // Ignore an invalid content type; the body is still relayed.
        }
    }
    return res;
}

// Produces the enriched message: every original field is preserved and a
// top-level `address` field is added.
isolated function enrichMessage(MessageInput message, Address address) returns map<json>|error {
    json original = message.toJson();
    map<json> enriched = check original.ensureType();
    enriched["address"] = address.toJson();
    return enriched;
}
