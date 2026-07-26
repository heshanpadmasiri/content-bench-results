import ballerina/http;
import ballerina/uuid;

// ---------------------------------------------------------------------------
// Service A (claim-generating side) on port `serviceAPort` (52039).
//
// Accepts the original message, stores only `userId` in Redis under a claim
// key, replaces `userId` with an opaque `messageId`, and forwards the rest to
// the intermediary.
// ---------------------------------------------------------------------------
service / on new http:Listener(serviceAPort) {

    isolated resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    isolated resource function post messages(MessageInput 'input)
            returns http:Response|error {

        // Non-empty validation (types/presence are already enforced by binding).
        if isBlank('input.userId) || isBlank('input.userName) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }
        UserAddress addr = 'input.userAddress;
        if isBlank(addr.street) || isBlank(addr.city) || isBlank(addr.state)
                || isBlank(addr.postalCode) || isBlank(addr.country) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        // Full JSON view (mutable clone) preserving every field, nested or not.
        map<json> message = <map<json>>'input.toJson();

        // Reject input that already carries reserved top-level fields, before
        // touching Redis or the intermediary.
        if message.hasKey("messageId") || message.hasKey("deliveryAddress") {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        // Opaque, unique id that is not derived from / equal to the user id.
        string messageId = string `message-${uuid:createType4AsString()}`;

        // Store only the original userId under the claim key with a 5-min TTL.
        _ = check redisClient->setEx(string `claim:${messageId}`, 'input.userId,
                claimTtlSeconds);

        // Swap userId -> messageId, keep everything else, forward to intermediary.
        _ = message.remove("userId");
        message["messageId"] = messageId;

        [http:Response, int] [resp, _] =
                forward(intermediaryClient, "/claimed-messages", message);
        return resp;
    }
}

// ---------------------------------------------------------------------------
// Service B (claim-resolving side) on port `serviceBPort` (52040).
//
// Receives the claimed message, looks up the original `userId` from Redis,
// restores it, forwards to the final endpoint, and deletes the claim only on a
// successful (2xx) delivery.
// ---------------------------------------------------------------------------
service / on new http:Listener(serviceBPort) {

    isolated resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    isolated resource function post messages(ClaimedInput 'input)
            returns http:Response|error {

        if isBlank('input.messageId) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        map<json> message = <map<json>>'input.toJson();

        // Reject payloads that already carry a top-level userId.
        if message.hasKey("userId") {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        string claimKey = string `claim:${'input.messageId}`;
        string? userId = check redisClient->get(claimKey);
        if userId is () {
            // No such claim; do not contact the final endpoint.
            return statusResponse(http:STATUS_NOT_FOUND);
        }

        // Swap messageId -> userId, keep everything else, forward downstream.
        _ = message.remove("messageId");
        message["userId"] = userId;

        [http:Response, int] [resp, status] =
                forward(finalClient, "/deliveries", message);

        // Delete the claim only after a confirmed 2xx delivery; otherwise retain
        // it so the message can be retried.
        if status >= 200 && status < 300 {
            _ = check redisClient->del([claimKey]);
        }
        return resp;
    }
}
