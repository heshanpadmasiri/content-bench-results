import ballerina/http;
import ballerina/log;

listener http:Listener serviceBListener = new (50556);

service / on serviceBListener {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(http:Request request)
            returns http:Accepted|http:BadRequest|http:NotFound|http:BadGateway|http:Response {

        json|error payloadResult = request.getJsonPayload();
        if payloadResult is error {
            return <http:BadRequest>{};
        }
        json payload = payloadResult;
        if payload !is map<json> {
            return <http:BadRequest>{};
        }
        map<json> payloadMap = payload;

        // A claimed message must not already carry a userId.
        if payloadMap.hasKey("userId") {
            return <http:BadRequest>{};
        }

        // Require a non-empty string messageId.
        ClaimedMessage|error validated = payload.cloneWithType();
        if validated is error {
            return <http:BadRequest>{};
        }
        ClaimedMessage message = validated;
        string messageId = message.messageId;
        if messageId.trim() == "" {
            return <http:BadRequest>{};
        }

        string claimKey = string `claim:${messageId}`;

        // Look up the claim; absent claim -> 404, no downstream call.
        string|error? claimResult = redisClient->get(claimKey);
        if claimResult is error {
            log:printError("failed to read claim from redis", messageId = messageId);
            return <http:BadGateway>{};
        }
        string? storedUserId = claimResult;
        if storedUserId is () {
            return <http:NotFound>{};
        }
        string userId = storedUserId;

        // Restore userId, drop messageId, preserve everything else.
        map<json> forwardBody = payloadMap.clone();
        _ = forwardBody.remove("messageId");
        forwardBody["userId"] = userId;

        http:Response|error downstream = finalClient->post("/deliveries", message = forwardBody);
        if downstream is error {
            return <http:BadGateway>{};
        }
        int statusCode = downstream.statusCode;
        boolean success = isSuccessStatus(statusCode);
        if success {
            // Delete the claim only after a confirmed 2xx delivery.
            int|error deleteResult = redisClient->del([claimKey]);
            if deleteResult is error {
                log:printError("delivery succeeded but claim delete failed", messageId = messageId);
            }
            return <http:Accepted>{};
        }
        // Non-2xx: retain the claim for retry and relay the exact status/body.
        return downstream;
    }
}
