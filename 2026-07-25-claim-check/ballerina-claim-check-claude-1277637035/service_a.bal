import ballerina/http;
import ballerina/uuid;

listener http:Listener serviceAListener = new (serviceAPort);

// Service A — the claim-check writer.
service / on serviceAListener {

    resource function get health() returns http:Ok {
        return {body: "ready"};
    }

    resource function post messages(http:Request request) returns http:Response {
        json|error payloadResult = request.getJsonPayload();
        if payloadResult is error {
            return statusResponse(statusCode = 400);
        }
        json payload = payloadResult;

        // Structured validation of the required fields and their types.
        ServiceAInput|error validated = payload.cloneWithType();
        if validated is error {
            return statusResponse(statusCode = 400);
        }
        ServiceAInput input = validated;
        if !isNonEmpty(value = input.userId) || !isNonEmpty(value = input.userName) {
            return statusResponse(statusCode = 400);
        }
        Address userAddress = input.userAddress;
        boolean addressValid = isNonEmpty(value = userAddress.street)
            && isNonEmpty(value = userAddress.city)
            && isNonEmpty(value = userAddress.state)
            && isNonEmpty(value = userAddress.postalCode)
            && isNonEmpty(value = userAddress.country);
        if !addressValid {
            return statusResponse(statusCode = 400);
        }

        // Generic view for field-preserving mutation and reserved-key checks.
        Message|error messageResult = payload.cloneWithType();
        if messageResult is error {
            return statusResponse(statusCode = 400);
        }
        Message message = messageResult;
        anydata existingMessageId = message["messageId"];
        anydata existingDeliveryAddress = message["deliveryAddress"];
        if existingMessageId != () || existingDeliveryAddress != () {
            return statusResponse(statusCode = 400);
        }

        // Opaque, unique id that is not derived from the user id.
        string messageId = "message-" + uuid:createType4AsString();
        string userId = input.userId;

        error? storeResult = storeClaim(messageId = messageId, userId = userId);
        if storeResult is error {
            return statusResponse(statusCode = 500);
        }

        // Strip userId, add messageId, keep every other field intact.
        _ = message.remove("userId");
        message["messageId"] = messageId;
        json forwardBody = message.toJson();

        http:Response|error downstream = intermediaryClient->post(path = intermediaryPath, message = forwardBody);
        return mapDownstream(downstream = downstream);
    }
}
