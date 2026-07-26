import ballerina/http;

// Maps a downstream call result to this service's response contract:
//  - any 2xx  -> 202 Accepted with empty body
//  - 4xx/5xx  -> relay the exact status and body
//  - no reach -> 502 Bad Gateway
isolated function relayDownstream(http:Response|error downstream)
        returns http:Accepted|http:BadGateway|http:Response {
    if downstream is error {
        return <http:BadGateway>{};
    }
    int statusCode = downstream.statusCode;
    if statusCode >= 200 && statusCode < 300 {
        return <http:Accepted>{};
    }
    return downstream;
}

isolated function isSuccessStatus(int statusCode) returns boolean {
    return statusCode >= 200 && statusCode < 300;
}
