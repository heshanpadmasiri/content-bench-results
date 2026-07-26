import ballerina/http;

const int serviceAPort = 50270;
const int serviceBPort = 50271;

const string intermediaryUrl = "http://127.0.0.1:50273";
const string finalUrl = "http://127.0.0.1:50274";

const string intermediaryPath = "/claimed-messages";
const string finalPath = "/deliveries";

const string claimKeyPrefix = "claim:";
const int claimTtlSeconds = 300;

// Loosely-specified inbound payloads: open records preserve every extra field
// (including nested ones) so nothing is lost when the message is forwarded.
public type UserAddress record {|
    string street;
    string city;
    string state;
    string postalCode;
    string country;
    json...;
|};

public type InboundMessageA record {|
    string userId;
    string userName;
    UserAddress userAddress;
    json...;
|};

public type InboundMessageB record {|
    string messageId;
    json...;
|};

isolated function isBlank(string value) returns boolean {
    string trimmed = value.trim();
    return trimmed.length() == 0;
}

isolated function statusResponse(int statusCode) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    return response;
}

// Turn a downstream response into what this service returns:
// - 2xx  -> 202 with empty body
// - else -> the exact status and body relayed back
isolated function relayResponse(http:Response downstream) returns http:Response {
    int statusCode = downstream.statusCode;
    if statusCode >= 200 && statusCode < 300 {
        return statusResponse(statusCode = 202);
    }
    http:Response relayed = new;
    relayed.statusCode = statusCode;
    byte[]|error payload = downstream.getBinaryPayload();
    if payload is byte[] {
        string contentType = downstream.getContentType();
        if contentType.length() == 0 {
            relayed.setBinaryPayload(payload);
        } else {
            relayed.setBinaryPayload(payload, contentType = contentType);
        }
    }
    return relayed;
}
