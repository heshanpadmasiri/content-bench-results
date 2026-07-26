import ballerina/http;
import ballerina/uuid;

// Open records so any additional fields (anywhere) are preserved.
type Address readonly & record {
    string street;
    string city;
    string state;
    string postalCode;
    string country;
};

type ServiceAInput readonly & record {
    string userId;
    string userName;
    Address userAddress;
};

type ServiceBInput readonly & record {
    string messageId;
};

// Service A: check-in. Stores userId in Redis and forwards the claimed message.
service / on new http:Listener(serviceAPort) {

    isolated resource function get health() returns http:Ok {
        return http:OK;
    }

    isolated resource function post messages(ServiceAInput input) returns http:Response|error {
        // A mutable JSON view that retains every incoming field.
        map<json> data = check input.toJson().cloneWithType();

        // Reject input that already carries reserved top-level fields.
        if data.hasKey("messageId") || data.hasKey("deliveryAddress") {
            return badRequest();
        }

        // Required non-empty string fields.
        if !isNonEmpty(input.userId) || !isNonEmpty(input.userName) {
            return badRequest();
        }
        Address addr = input.userAddress;
        if !isNonEmpty(addr.street) || !isNonEmpty(addr.city) || !isNonEmpty(addr.state)
                || !isNonEmpty(addr.postalCode) || !isNonEmpty(addr.country) {
            return badRequest();
        }

        // Opaque message id, not derived from the user id.
        string messageId = "message-" + uuid:createType4AsString();

        // Store only the original userId under claim:<messageId> with a 5-minute TTL.
        _ = check redisClient->setEx("claim:" + messageId, input.userId, claimTtlSeconds);

        // Remove userId, add messageId, preserve everything else.
        _ = data.removeIfHasKey("userId");
        data["messageId"] = messageId;

        http:Response|error resp = intermediaryClient->post(intermediaryPath, data);
        if resp is error {
            return badGateway();
        }
        if isSuccess(resp.statusCode) {
            return acceptedEmpty();
        }
        return relayResponse(resp);
    }
}

// Service B: check-out. Restores userId from Redis and forwards the delivery.
service / on new http:Listener(serviceBPort) {

    isolated resource function get health() returns http:Ok {
        return http:OK;
    }

    isolated resource function post messages(ServiceBInput input) returns http:Response|error {
        map<json> data = check input.toJson().cloneWithType();

        // Reject payloads that already carry a userId.
        if data.hasKey("userId") {
            return badRequest();
        }
        if !isNonEmpty(input.messageId) {
            return badRequest();
        }

        string claimKey = "claim:" + input.messageId;
        string? userId = check redisClient->get(claimKey);
        if userId is () {
            return notFound();
        }

        // Remove messageId, restore userId, preserve everything else.
        _ = data.removeIfHasKey("messageId");
        data["userId"] = userId;

        http:Response|error resp = finalClient->post(finalPath, data);
        if resp is error {
            return badGateway();
        }
        if isSuccess(resp.statusCode) {
            // Only drop the claim once the final endpoint confirms delivery.
            _ = check redisClient->del([claimKey]);
            return acceptedEmpty();
        }
        // Retain the claim so a failed delivery can be retried.
        return relayResponse(resp);
    }
}
