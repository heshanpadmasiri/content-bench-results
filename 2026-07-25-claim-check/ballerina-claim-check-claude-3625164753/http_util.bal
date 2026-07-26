import ballerina/http;

// Outcome of forwarding a message to a downstream endpoint.
type RelayResult record {|
    // Response to return to the caller of our own service.
    http:Response response;
    // True only when the downstream call returned a 2xx status.
    boolean succeeded;
|};

// Build a bodyless response carrying only a status code.
function statusResponse(int statusCode) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    return response;
}

// Forward a JSON body to a downstream endpoint and map its result:
// - 2xx        -> 202 Accepted, empty body, succeeded = true
// - 4xx / 5xx  -> relay the exact status and body, succeeded = false
// - unreachable -> 502 Bad Gateway, succeeded = false
function relayPost(http:Client targetClient, string path, map<json> body) returns RelayResult {
    http:Response|error downstream = targetClient->post(path = path, message = body);
    if downstream is error {
        return {response: statusResponse(statusCode = http:STATUS_BAD_GATEWAY), succeeded: false};
    }
    http:Response received = downstream;
    int statusCode = received.statusCode;
    if statusCode >= 200 && statusCode < 300 {
        return {response: statusResponse(statusCode = http:STATUS_ACCEPTED), succeeded: true};
    }
    return {response: received, succeeded: false};
}
