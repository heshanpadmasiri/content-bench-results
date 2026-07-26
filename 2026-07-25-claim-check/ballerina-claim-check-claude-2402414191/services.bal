import ballerina/http;
import ballerina/log;
import ballerinax/redis;

// ---------------------------------------------------------------------------
// Service A (port 51136): stores the claim and forwards to the intermediary.
// ---------------------------------------------------------------------------
service / on new http:Listener(servicePortA) {

    resource function get health() returns http:Ok {
        return {body: {status: "UP"}};
    }

    // Malformed or invalid input (missing/empty required fields, wrong types)
    // is rejected with 400 automatically by payload binding + constraint
    // validation before this function runs.
    resource function post messages(UserMessage message)
            returns http:Response|http:BadRequest|error {
        map<json> full = check message.toJson().ensureType();

        // Reject input that already carries these top-level fields, before
        // touching Redis or the intermediary.
        if full.hasKey("messageId") || full.hasKey("deliveryAddress") {
            http:BadRequest badRequest =
                {body: "top-level 'messageId' or 'deliveryAddress' is not allowed"};
            return badRequest;
        }

        string messageId = generateMessageId();
        string userId = message.userId;

        // Store only the original userId, keyed by messageId, with a 5-min TTL.
        _ = check redisClient->setEx(CLAIM_KEY_PREFIX + messageId, userId, claimTtlSeconds);

        // Remove userId, add messageId, preserve every other field/value.
        _ = full.remove("userId");
        full["messageId"] = messageId;

        http:Response|http:ClientError downstream =
            intermediaryClient->post(INTERMEDIARY_PATH, full);
        return relayResponse(downstream);
    }
}

// ---------------------------------------------------------------------------
// Service B (port 51137): resolves the claim and forwards to the final endpoint.
// ---------------------------------------------------------------------------
service / on new http:Listener(servicePortB) {

    resource function get health() returns http:Ok {
        return {body: {status: "UP"}};
    }

    resource function post messages(ClaimedMessage message)
            returns http:Response|http:BadRequest|http:NotFound|error {
        map<json> full = check message.toJson().ensureType();

        // A payload from A never contains userId; reject it if present.
        if full.hasKey("userId") {
            http:BadRequest badRequest = {body: "top-level 'userId' is not allowed"};
            return badRequest;
        }

        string messageId = message.messageId;
        string key = CLAIM_KEY_PREFIX + messageId;

        string? userId = check redisClient->get(key);
        if userId is () {
            http:NotFound notFound = {body: "claim not found"};
            return notFound;
        }

        // Remove messageId, restore userId, preserve every other field/value.
        _ = full.remove("messageId");
        full["userId"] = userId;

        http:Response|http:ClientError downstream =
            finalClient->post(FINAL_PATH, full);

        // Delete the claim only after a confirmed 2xx; retain it otherwise so
        // the message can be retried.
        if downstream is http:Response && downstream.statusCode >= 200
                && downstream.statusCode <= 299 {
            int|redis:Error delResult = redisClient->del([key]);
            if delResult is redis:Error {
                log:printError("failed to delete claim after successful delivery",
                    'error = delResult, key = key);
            }
        }
        return relayResponse(downstream);
    }
}
