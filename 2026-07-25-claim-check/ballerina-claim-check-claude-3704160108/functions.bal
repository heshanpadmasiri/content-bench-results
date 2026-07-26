import ballerina/http;

// Builds a 202 Accepted response with an empty body.
isolated function acceptedEmpty() returns http:Response {
    http:Response res = new;
    res.statusCode = http:STATUS_ACCEPTED;
    res.setPayload(());
    return res;
}

// Builds a 502 Bad Gateway response (downstream unreachable).
isolated function badGateway() returns http:Response {
    http:Response res = new;
    res.statusCode = http:STATUS_BAD_GATEWAY;
    res.setPayload(());
    return res;
}

// Builds a 400 Bad Request response.
isolated function badRequest() returns http:Response {
    http:Response res = new;
    res.statusCode = http:STATUS_BAD_REQUEST;
    res.setPayload(());
    return res;
}

// Builds a 404 Not Found response.
isolated function notFound() returns http:Response {
    http:Response res = new;
    res.statusCode = http:STATUS_NOT_FOUND;
    res.setPayload(());
    return res;
}

// Relays a downstream response exactly: preserves status code and raw body.
isolated function relayResponse(http:Response downstream) returns http:Response|error {
    http:Response res = new;
    res.statusCode = downstream.statusCode;
    byte[] body = check downstream.getBinaryPayload();
    string contentType = downstream.getContentType();
    res.setBinaryPayload(body);
    if contentType.length() > 0 {
        check res.setContentType(contentType);
    }
    return res;
}

// True when the status is in the 2xx range.
isolated function isSuccess(int statusCode) returns boolean {
    return statusCode >= 200 && statusCode <= 299;
}

// True when the string is non-empty after trimming.
isolated function isNonEmpty(anydata value) returns boolean {
    return value is string && value.trim().length() > 0;
}
