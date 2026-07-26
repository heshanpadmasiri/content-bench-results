import ballerina/http;
import ballerina/uuid;

// Generate a unique, opaque message id. Based on a random UUIDv4, so it is
// never derived from or equal to any user id.
isolated function generateMessageId() returns string {
    return "message-" + uuid:createType4AsString();
}

// Map a downstream call result to the response this service returns:
//   - any 2xx           -> 202 Accepted with an empty body
//   - any 4xx / 5xx     -> relay the exact status code and body
//   - unreachable/error -> 502 Bad Gateway
isolated function relayResponse(http:Response|http:ClientError downstream) returns http:Response {
    http:Response res = new;
    if downstream is http:ClientError {
        res.statusCode = http:STATUS_BAD_GATEWAY;
        return res;
    }
    int code = downstream.statusCode;
    if code >= 200 && code <= 299 {
        res.statusCode = http:STATUS_ACCEPTED;
        return res;
    }
    res.statusCode = code;
    byte[]|http:ClientError body = downstream.getBinaryPayload();
    if body is byte[] {
        string contentType = downstream.getContentType();
        res.setBinaryPayload(body, contentType == "" ? () : contentType);
    }
    return res;
}
