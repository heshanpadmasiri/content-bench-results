import ballerina/http;

// Returns true when the given string has non-whitespace content.
isolated function isNonEmpty(string value) returns boolean {
    string trimmed = value.trim();
    return trimmed.length() > 0;
}

// Builds a response carrying only a status code and an empty body.
isolated function statusResponse(int statusCode) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    return response;
}

// Maps a downstream HTTP response to this service's response, per the shared rules:
//   - any 2xx  -> 202 with an empty body
//   - 4xx/5xx  -> relay the exact status and body
// The caller handles the unreachable (502) case separately.
isolated function relayDownstream(http:Response downstream) returns http:Response {
    int statusCode = downstream.statusCode;
    if statusCode >= 200 && statusCode < 300 {
        return statusResponse(http:STATUS_ACCEPTED);
    }
    return downstream;
}
