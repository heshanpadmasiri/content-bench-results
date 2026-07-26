import ballerina/http;
import ballerina/log;

final http:Client finalClient = check new (finalUrl);

listener http:Listener serviceBListener = new (serviceBPort);

service / on serviceBListener {

    resource function get health() returns http:Ok {
        return http:OK;
    }

    resource function post messages(@http:Payload json payload) returns http:Response {
        InboundMessageB|error inboundResult = payload.cloneWithType();
        if inboundResult is error {
            return statusResponse(statusCode = 400);
        }
        InboundMessageB inbound = inboundResult;

        if isBlank(value = inbound.messageId) {
            return statusResponse(statusCode = 400);
        }

        // A restored payload must not already carry userId.
        json? existingUserId = inbound["userId"];
        if existingUserId !is () {
            return statusResponse(statusCode = 400);
        }

        string messageId = inbound.messageId;
        string?|error claimResult = readClaim(messageId = messageId);
        if claimResult is error {
            log:printError("failed to read claim from redis", messageId = messageId);
            return statusResponse(statusCode = 502);
        }
        if claimResult is () {
            return statusResponse(statusCode = 404);
        }
        string userId = claimResult;

        map<json>|error outboundResult = payload.cloneWithType();
        if outboundResult is error {
            return statusResponse(statusCode = 400);
        }
        map<json> outbound = outboundResult;
        _ = outbound.remove("messageId");
        outbound["userId"] = userId;

        http:Response|error downstream = finalClient->post(finalPath, message = outbound);
        if downstream is error {
            log:printError("final endpoint unreachable", messageId = messageId);
            return statusResponse(statusCode = 502);
        }

        int statusCode = downstream.statusCode;
        if statusCode >= 200 && statusCode < 300 {
            // Delete the claim only after a confirmed successful delivery.
            error? deleteResult = deleteClaim(messageId = messageId);
            if deleteResult is error {
                log:printError("failed to delete claim after delivery", messageId = messageId);
            }
        }
        return relayResponse(downstream = downstream);
    }
}
