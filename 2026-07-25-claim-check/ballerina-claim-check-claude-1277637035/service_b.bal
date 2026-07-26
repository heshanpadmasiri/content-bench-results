import ballerina/http;

listener http:Listener serviceBListener = new (serviceBPort);

// Service B — the claim-check reader.
service / on serviceBListener {

    resource function get health() returns http:Ok {
        return {body: "ready"};
    }

    resource function post messages(http:Request request) returns http:Response {
        json|error payloadResult = request.getJsonPayload();
        if payloadResult is error {
            return statusResponse(statusCode = 400);
        }
        json payload = payloadResult;

        Message|error messageResult = payload.cloneWithType();
        if messageResult is error {
            return statusResponse(statusCode = 400);
        }
        Message message = messageResult;

        // Reject a payload that already carries a userId.
        anydata existingUserId = message["userId"];
        if existingUserId != () {
            return statusResponse(statusCode = 400);
        }

        // Require a non-empty string messageId.
        anydata messageIdValue = message["messageId"];
        if messageIdValue !is string {
            return statusResponse(statusCode = 400);
        }
        string messageId = messageIdValue;
        if !isNonEmpty(value = messageId) {
            return statusResponse(statusCode = 400);
        }

        string|error? claimResult = getClaim(messageId = messageId);
        if claimResult is error {
            return statusResponse(statusCode = 500);
        }
        string? claimValue = claimResult;
        if claimValue is () {
            return statusResponse(statusCode = 404);
        }
        string userId = claimValue;

        // Strip messageId, restore userId, keep every other field intact.
        _ = message.remove("messageId");
        message["userId"] = userId;
        json forwardBody = message.toJson();

        http:Response|error downstream = finalClient->post(path = finalPath, message = forwardBody);
        if downstream is error {
            return statusResponse(statusCode = 502);
        }
        int statusCode = downstream.statusCode;
        if statusCode >= 200 && statusCode < 300 {
            // Delivery succeeded: safe to release the claim.
            error? deleteResult = deleteClaim(messageId = messageId);
            if deleteResult is error {
                // Delivery already succeeded; the stale key will expire via TTL.
            }
            return statusResponse(statusCode = 202);
        }
        // Retain the claim on failure so the message can be retried.
        return downstream;
    }
}
