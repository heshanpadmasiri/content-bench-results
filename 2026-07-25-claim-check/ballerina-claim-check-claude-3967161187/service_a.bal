import ballerina/http;
import ballerina/log;
import ballerina/uuid;

final http:Client intermediaryClient = check new (intermediaryUrl);

listener http:Listener serviceAListener = new (serviceAPort);

service / on serviceAListener {

    resource function get health() returns http:Ok {
        return http:OK;
    }

    resource function post messages(@http:Payload json payload) returns http:Response {
        InboundMessageA|error inboundResult = payload.cloneWithType();
        if inboundResult is error {
            return statusResponse(statusCode = 400);
        }
        InboundMessageA inbound = inboundResult;

        if isBlank(value = inbound.userId) || isBlank(value = inbound.userName) {
            return statusResponse(statusCode = 400);
        }
        UserAddress address = inbound.userAddress;
        if isBlank(value = address.street) || isBlank(value = address.city)
                || isBlank(value = address.state) || isBlank(value = address.postalCode)
                || isBlank(value = address.country) {
            return statusResponse(statusCode = 400);
        }

        // Reject input that already carries the claim-check output fields.
        json? existingMessageId = inbound["messageId"];
        json? existingDeliveryAddress = inbound["deliveryAddress"];
        if existingMessageId !is () || existingDeliveryAddress !is () {
            return statusResponse(statusCode = 400);
        }

        string userId = inbound.userId;
        string messageId = "message-" + uuid:createType4AsString();

        error? storeResult = storeClaim(messageId = messageId, userId = userId);
        if storeResult is error {
            log:printError("failed to store claim in redis", messageId = messageId);
            return statusResponse(statusCode = 502);
        }

        map<json>|error outboundResult = payload.cloneWithType();
        if outboundResult is error {
            return statusResponse(statusCode = 400);
        }
        map<json> outbound = outboundResult;
        _ = outbound.remove("userId");
        outbound["messageId"] = messageId;

        http:Response|error downstream = intermediaryClient->post(intermediaryPath, message = outbound);
        if downstream is error {
            log:printError("intermediary unreachable", messageId = messageId);
            return statusResponse(statusCode = 502);
        }
        return relayResponse(downstream = downstream);
    }
}
