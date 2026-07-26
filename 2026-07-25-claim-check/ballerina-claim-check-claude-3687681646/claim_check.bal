import ballerina/http;
import ballerina/uuid;
import ballerinax/redis;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

// Fixed ports for the two services.
const int SERVICE_A_PORT = 58319;
const int SERVICE_B_PORT = 58320;

// Redis coordinates (running with no password, database 0).
const string REDIS_HOST = "127.0.0.1";
const int REDIS_PORT = 58321;
const int REDIS_DB = 0;

// Claim key prefix and five-minute TTL (in seconds).
const string CLAIM_PREFIX = "claim:";
const int CLAIM_TTL_SECONDS = 300;

// Downstream endpoints.
const string INTERMEDIARY_BASE = "http://127.0.0.1:58322";
const string INTERMEDIARY_PATH = "/claimed-messages";
const string FINAL_BASE = "http://127.0.0.1:58323";
const string FINAL_PATH = "/deliveries";

// Address sub-fields that must be present and non-empty.
final string[] & readonly ADDRESS_FIELDS = ["street", "city", "state", "postalCode", "country"];

// ---------------------------------------------------------------------------
// Shared clients (created once, used at request time)
// ---------------------------------------------------------------------------

final redis:Client redisClient = check new ({
    connection: {
        host: REDIS_HOST,
        port: REDIS_PORT,
        options: {
            database: REDIS_DB
        }
    }
});

final http:Client intermediaryClient = check new (INTERMEDIARY_BASE);
final http:Client finalClient = check new (FINAL_BASE);

// ---------------------------------------------------------------------------
// Response helpers
// ---------------------------------------------------------------------------

// Build a bodiless response with the given status code.
isolated function statusOnly(int statusCode) returns http:Response {
    http:Response res = new;
    res.statusCode = statusCode;
    return res;
}

// Relay the exact status code and body of a downstream response back to the caller.
isolated function relay(http:Response downstream) returns http:Response {
    http:Response out = new;
    out.statusCode = downstream.statusCode;
    byte[]|http:ClientError payload = downstream.getBinaryPayload();
    if payload is byte[] {
        out.setBinaryPayload(payload);
    }
    string contentType = downstream.getContentType();
    if contentType.trim() != "" {
        error? e = out.setContentType(contentType);
        if e is error {
            // Ignore an invalid content type; the body is still relayed.
        }
    }
    return out;
}

// True when the downstream response carries a 2xx status code.
isolated function isSuccess(http:Response downstream) returns boolean {
    int status = downstream.statusCode;
    return status >= 200 && status < 300;
}

// Map a downstream response/error to the caller-facing response for the
// simple case (no post-success side effect):
//   - transport failure  -> 502
//   - 2xx                -> 202 (empty body)
//   - otherwise          -> relay exact status and body
isolated function finalizeResponse(http:Response|http:ClientError result) returns http:Response {
    if result is http:ClientError {
        // Downstream could not be reached.
        return statusOnly(http:STATUS_BAD_GATEWAY);
    }
    if isSuccess(result) {
        return statusOnly(http:STATUS_ACCEPTED);
    }
    return relay(result);
}

// ---------------------------------------------------------------------------
// Validation helpers
// ---------------------------------------------------------------------------

// A non-empty string is a JSON string value with length greater than zero.
isolated function isNonEmptyString(json value) returns boolean {
    return value is string && value.length() > 0;
}

// ---------------------------------------------------------------------------
// Service A - port 58319
// ---------------------------------------------------------------------------

service / on new http:Listener(SERVICE_A_PORT) {

    isolated resource function get health() returns http:Ok {
        return {body: {status: "ok"}};
    }

    isolated resource function post messages(http:Request req) returns http:Response {
        json|error parsed = req.getJsonPayload();
        if parsed is error {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }
        if parsed !is map<json> {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }
        map<json> obj = parsed;

        // Reject input already carrying fields that Service A is responsible for.
        if obj.hasKey("messageId") || obj.hasKey("deliveryAddress") {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }

        // userId and userName must be non-empty strings.
        json userId = obj["userId"];
        if !isNonEmptyString(userId) {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }
        if !isNonEmptyString(obj["userName"]) {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }

        // userAddress must be an object with non-empty string sub-fields.
        json userAddress = obj["userAddress"];
        if userAddress !is map<json> {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }
        foreach string fieldName in ADDRESS_FIELDS {
            if !isNonEmptyString(userAddress[fieldName]) {
                return statusOnly(http:STATUS_BAD_REQUEST);
            }
        }

        // Input is valid. Generate an opaque message ID that is not derived
        // from or equal to the user ID.
        string originalUserId = <string>userId;
        string messageId = "msg-" + uuid:createType4AsString();

        // Store only the original userId in Redis with a five-minute TTL.
        string|redis:Error stored = redisClient->setEx(CLAIM_PREFIX + messageId, originalUserId, CLAIM_TTL_SECONDS);
        if stored is redis:Error {
            return statusOnly(http:STATUS_INTERNAL_SERVER_ERROR);
        }

        // Remove userId, add messageId, preserve every other field/value.
        _ = obj.remove("userId");
        obj["messageId"] = messageId;

        // Forward only the JSON body to the intermediary.
        http:Response|http:ClientError result = intermediaryClient->post(INTERMEDIARY_PATH, obj);
        return finalizeResponse(result);
    }
}

// ---------------------------------------------------------------------------
// Service B - port 58320
// ---------------------------------------------------------------------------

service / on new http:Listener(SERVICE_B_PORT) {

    isolated resource function get health() returns http:Ok {
        return {body: {status: "ok"}};
    }

    isolated resource function post messages(http:Request req) returns http:Response {
        json|error parsed = req.getJsonPayload();
        if parsed is error {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }
        if parsed !is map<json> {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }
        map<json> obj = parsed;

        // Reject a payload that already carries a userId.
        if obj.hasKey("userId") {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }

        // messageId must be a non-empty string.
        json messageId = obj["messageId"];
        if !isNonEmptyString(messageId) {
            return statusOnly(http:STATUS_BAD_REQUEST);
        }
        string claimKey = CLAIM_PREFIX + <string>messageId;

        // Look up the claim in Redis.
        string|redis:Error? claimValue = redisClient->get(claimKey);
        if claimValue is redis:Error {
            return statusOnly(http:STATUS_INTERNAL_SERVER_ERROR);
        }
        if claimValue is () {
            // No such claim -> do not contact the final endpoint.
            return statusOnly(http:STATUS_NOT_FOUND);
        }
        string userId = claimValue;

        // Remove messageId, restore userId, preserve all other fields.
        _ = obj.remove("messageId");
        obj["userId"] = userId;

        // Forward to the final endpoint.
        http:Response|http:ClientError result = finalClient->post(FINAL_PATH, obj);
        if result is http:ClientError {
            // Final endpoint unreachable: retain the claim so it can be retried.
            return statusOnly(http:STATUS_BAD_GATEWAY);
        }
        if isSuccess(result) {
            // Delete the claim only after a successful (2xx) delivery.
            int|redis:Error deleted = redisClient->del([claimKey]);
            if deleted is redis:Error {
                // Delivery succeeded; a failed cleanup must not fail the caller.
                // The claim's TTL guarantees it is eventually removed.
            }
            return statusOnly(http:STATUS_ACCEPTED);
        }
        // 4xx/5xx: relay exactly and retain the claim for retry.
        return relay(result);
    }
}
