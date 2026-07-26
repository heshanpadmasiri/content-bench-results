import ballerina/http;
import ballerina/uuid;
import ballerinax/redis;

// ---------------------------------------------------------------------------
// Backend configuration (owned by the benchmark, already running).
// ---------------------------------------------------------------------------

const string REDIS_HOST = "127.0.0.1";
const int REDIS_PORT = 59214;
const int REDIS_DB = 0;
const int CLAIM_TTL_SECONDS = 300; // five minutes

const string INTERMEDIARY_URL = "http://127.0.0.1:59215";
const string INTERMEDIARY_PATH = "/claimed-messages";

const string FINAL_URL = "http://127.0.0.1:59216";
const string FINAL_PATH = "/deliveries";

// ---------------------------------------------------------------------------
// Shared clients (isolated, final => usable from isolated resource functions).
// ---------------------------------------------------------------------------

final redis:Client redisClient = check new ({
    connection: {
        host: REDIS_HOST,
        port: REDIS_PORT,
        options: {database: REDIS_DB}
    }
});

final http:Client intermediaryClient = check new (INTERMEDIARY_URL);
final http:Client finalClient = check new (FINAL_URL);

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

isolated function badRequest(string message) returns http:Response {
    http:Response res = new;
    res.statusCode = 400;
    res.setJsonPayload({'error: message});
    return res;
}

isolated function simpleResponse(int statusCode) returns http:Response {
    http:Response res = new;
    res.statusCode = statusCode;
    return res;
}

// Returns true when the JSON value is a non-empty string.
isolated function isNonEmptyString(json value) returns boolean {
    return value is string && value.length() > 0;
}

// Returns true when an HTTP status code is in the 2xx range.
isolated function isSuccess(int statusCode) returns boolean {
    return statusCode >= 200 && statusCode < 300;
}

// Relay a downstream result that requires no post-success side effect (Service A).
// 2xx -> 202 empty body; 4xx/5xx -> exact status and body; transport error -> 502.
isolated function relayDownstream(http:Response|error result) returns http:Response {
    if result is error {
        return simpleResponse(502);
    }
    if isSuccess(result.statusCode) {
        return simpleResponse(202);
    }
    return result;
}

// ---------------------------------------------------------------------------
// Service A -- port 59212.
// ---------------------------------------------------------------------------

listener http:Listener listenerA = new (59212);

service / on listenerA {

    isolated resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    isolated resource function post messages(http:Request request) returns http:Response {
        json|error payload = request.getJsonPayload();
        if payload is error || payload !is map<json> {
            return badRequest("Request body must be a JSON object");
        }
        map<json> message = <map<json>>payload;

        // Reject input already carrying reserved top-level fields.
        if message.hasKey("messageId") || message.hasKey("deliveryAddress") {
            return badRequest("Input must not contain 'messageId' or 'deliveryAddress'");
        }

        // Validate userId and userName.
        json userIdValue = message["userId"];
        if !isNonEmptyString(userIdValue) {
            return badRequest("'userId' must be a non-empty string");
        }
        if !isNonEmptyString(message["userName"]) {
            return badRequest("'userName' must be a non-empty string");
        }

        // Validate userAddress and its required string fields.
        json addressValue = message["userAddress"];
        if addressValue !is map<json> {
            return badRequest("'userAddress' must be an object");
        }
        string[] requiredAddressFields = ["street", "city", "state", "postalCode", "country"];
        foreach string fieldName in requiredAddressFields {
            if !isNonEmptyString(addressValue[fieldName]) {
                return badRequest(string `'userAddress.${fieldName}' must be a non-empty string`);
            }
        }

        string userId = <string>userIdValue;

        // Generate an opaque message ID not derived from the user ID.
        string messageId = "message-" + uuid:createType4AsString();

        // Store only the original userId in Redis with a five-minute TTL.
        string|redis:Error setResult =
            redisClient->setEx("claim:" + messageId, userId, CLAIM_TTL_SECONDS);
        if setResult is redis:Error {
            return simpleResponse(500);
        }

        // Remove userId, add messageId, preserve every other field/value.
        _ = message.remove("userId");
        message["messageId"] = messageId;

        // Forward the JSON body to the intermediary (never sending userId).
        http:Response|error result = intermediaryClient->post(INTERMEDIARY_PATH, message);
        return relayDownstream(result);
    }
}

// ---------------------------------------------------------------------------
// Service B -- port 59213.
// ---------------------------------------------------------------------------

listener http:Listener listenerB = new (59213);

service / on listenerB {

    isolated resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    isolated resource function post messages(http:Request request) returns http:Response {
        json|error payload = request.getJsonPayload();
        if payload is error || payload !is map<json> {
            return badRequest("Request body must be a JSON object");
        }
        map<json> message = <map<json>>payload;

        // Reject payloads that already carry a top-level userId.
        if message.hasKey("userId") {
            return badRequest("Input must not contain 'userId'");
        }

        // Require a non-empty string messageId.
        json messageIdValue = message["messageId"];
        if !isNonEmptyString(messageIdValue) {
            return badRequest("'messageId' must be a non-empty string");
        }
        string messageId = <string>messageIdValue;
        string claimKey = "claim:" + messageId;

        // Look up the claim in Redis.
        string|redis:Error? claimValue = redisClient->get(claimKey);
        if claimValue is redis:Error {
            return simpleResponse(500);
        }
        if claimValue is () {
            // No such claim.
            return simpleResponse(404);
        }
        string userId = claimValue;

        // Remove messageId, restore userId, preserve all other fields.
        _ = message.remove("messageId");
        message["userId"] = userId;

        // POST to the final endpoint; delete the claim only on 2xx success.
        http:Response|error result = finalClient->post(FINAL_PATH, message);
        if result is error {
            // Final endpoint could not be reached; retain the claim for retry.
            return simpleResponse(502);
        }
        if isSuccess(result.statusCode) {
            // Delete the claim only after a successful delivery. Best-effort:
            // if the delete fails the claim simply expires via its TTL.
            int|redis:Error delResult = redisClient->del([claimKey]);
            if delResult is redis:Error {
                // Intentionally ignored: delivery already succeeded.
            }
            return simpleResponse(202);
        }
        // Relay the exact 4xx/5xx status and body; retain the claim for retry.
        return result;
    }
}
