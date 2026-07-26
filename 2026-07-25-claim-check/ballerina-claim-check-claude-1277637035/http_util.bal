import ballerina/http;

// HTTP clients to the intermediary (Service A downstream) and the final
// endpoint (Service B downstream).
final http:Client intermediaryClient = check new (intermediaryBaseUrl);
final http:Client finalClient = check new (finalBaseUrl);

function isNonEmpty(string value) returns boolean {
    return value.trim().length() > 0;
}

// Build a response carrying only a status code and an empty body.
function statusResponse(int statusCode) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    return response;
}

// Map a downstream result to this service's response contract:
//  - unreachable downstream        -> 502
//  - any 2xx downstream status     -> 202 with an empty body
//  - any other status (4xx/5xx)    -> relay the exact status and body
function mapDownstream(http:Response|error downstream) returns http:Response {
    if downstream is error {
        return statusResponse(statusCode = 502);
    }
    int statusCode = downstream.statusCode;
    if statusCode >= 200 && statusCode < 300 {
        return statusResponse(statusCode = 202);
    }
    return downstream;
}
