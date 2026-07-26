import ballerina/http;

// Build a bare response carrying only a status code and an empty body.
isolated function statusResponse(int statusCode) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    return response;
}

// Copy a downstream response's exact status code and body so it can be
// relayed back to the original caller verbatim.
isolated function relayResponse(http:Response downstream) returns http:Response {
    http:Response response = new;
    response.statusCode = downstream.statusCode;

    byte[]|http:ClientError payload = downstream.getBinaryPayload();
    if payload is byte[] {
        response.setBinaryPayload(payload);
    }

    string contentType = downstream.getContentType();
    if contentType != "" {
        response.setHeader("content-type", contentType);
    }
    return response;
}

// Translate a downstream call result into the response contract shared by
// both services:
//   - any 2xx  -> 202 with an empty body
//   - 4xx/5xx  -> the exact status and body relayed back
//   - no reach -> 502
isolated function toClientResponse(http:Response|http:ClientError downstream) returns http:Response {
    if downstream is http:ClientError {
        return statusResponse(http:STATUS_BAD_GATEWAY);
    }
    if isSuccessStatus(downstream.statusCode) {
        return statusResponse(http:STATUS_ACCEPTED);
    }
    return relayResponse(downstream);
}

isolated function isSuccessStatus(int statusCode) returns boolean {
    return statusCode >= 200 && statusCode <= 299;
}

// A JSON string field is valid when it is present, is a string, and is not
// empty once surrounding whitespace is removed.
isolated function isNonEmptyString(json value) returns boolean {
    return value is string && value.trim().length() > 0;
}
