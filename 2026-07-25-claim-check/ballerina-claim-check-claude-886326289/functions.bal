import ballerina/http;

// ---- Input shapes ----
//
// Open records so that any additional fields (top-level or nested) are captured
// as rest fields and can be preserved when we re-serialize with `.toJson()`.

// Address block for Service A input. Open record: extra nested fields preserved.
public type UserAddress readonly & record {
    string street;
    string city;
    string state;
    string postalCode;
    string country;
};

// Service A input. Open record: `userId`, `userName`, `userAddress` are required
// and validated by the runtime; anything else is preserved as rest fields.
public type MessageInput readonly & record {
    string userId;
    string userName;
    UserAddress userAddress;
};

// Service B input. Only `messageId` is required; everything else is preserved.
public type ClaimedInput readonly & record {
    string messageId;
};

// ---- Helpers ----

isolated function isBlank(string s) returns boolean => s.trim().length() == 0;

// Build a bare http:Response carrying only a status code and an empty body.
isolated function statusResponse(int code) returns http:Response {
    http:Response r = new;
    r.statusCode = code;
    return r;
}

// Forward `body` to the given client/path and map the downstream outcome to the
// response contract shared by both services:
//   - downstream 2xx        -> 202 with an empty body
//   - downstream 4xx / 5xx  -> relay the exact status and body
//   - downstream unreachable -> 502
//
// Returns the downstream status code alongside the response so callers that need
// to act on success (e.g. deleting the Redis claim) can inspect it.
isolated function forward(http:Client cl, string path, map<json> body)
        returns [http:Response, int] {
    http:Response|error resp = cl->post(path, body);
    if resp is error {
        // Could not reach the downstream service.
        return [statusResponse(http:STATUS_BAD_GATEWAY), 0];
    }
    int status = resp.statusCode;
    if status >= 200 && status < 300 {
        return [statusResponse(http:STATUS_ACCEPTED), status];
    }
    // Relay the exact 4xx/5xx status and body untouched.
    return [resp, status];
}
