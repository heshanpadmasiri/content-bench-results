import ballerina/http;
import ballerina/log;
import ballerinax/redis;

// Inbound payload for Service B. Open so additional fields are preserved and
// forwarded unchanged.
type InboundMessageB record {|
    string messageId;
    anydata...;
|};

listener http:Listener serviceBListener = new (serviceBPort);

service / on serviceBListener {

    resource function get health() returns http:Ok {
        return http:OK;
    }

    resource function post messages(@http:Payload json payload) returns http:Response {
        // Must be a JSON object.
        map<json>|error topLevel = payload.cloneWithType();
        if topLevel is error {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }
        map<json> objectPayload = topLevel;

        // Reject payloads that already carry a userId.
        if objectPayload.hasKey("userId") {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        // Require a non-empty string messageId.
        InboundMessageB|error inbound = payload.cloneWithType();
        if inbound is error {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }
        InboundMessageB message = inbound;
        string messageId = message.messageId;
        if !isNonEmpty(messageId) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        string claimKey = claimKeyPrefix + messageId;

        // Read claim:<messageId> from Redis.
        string|redis:Error? stored = redisClient->get(key = claimKey);
        if stored is redis:Error {
            log:printError("failed to read claim from redis", 'error = stored);
            return statusResponse(http:STATUS_INTERNAL_SERVER_ERROR);
        }
        if stored is () {
            return statusResponse(http:STATUS_NOT_FOUND);
        }
        string userId = stored;

        // Remove messageId, restore userId, preserve every other field.
        map<json> forwarded = {};
        foreach string fieldKey in objectPayload.keys() {
            if fieldKey != "messageId" {
                json fieldValue = objectPayload.get(fieldKey);
                forwarded[fieldKey] = fieldValue;
            }
        }
        forwarded["userId"] = userId;

        // Forward the restored message to the final endpoint.
        http:Response|error downstream = finalClient->post(path = "/deliveries", message = forwarded);
        if downstream is error {
            log:printError("final endpoint unreachable", 'error = downstream);
            return statusResponse(http:STATUS_BAD_GATEWAY);
        }

        int statusCode = downstream.statusCode;
        if statusCode >= 200 && statusCode < 300 {
            // Delete the claim only after a successful 2xx delivery.
            int|redis:Error deleted = redisClient->del(keys = [claimKey]);
            if deleted is redis:Error {
                log:printError("failed to delete claim after delivery", 'error = deleted);
            }
            return statusResponse(http:STATUS_ACCEPTED);
        }

        // Relay 4xx/5xx exactly and retain the claim for retry.
        return downstream;
    }
}
