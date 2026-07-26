import ballerina/http;
import ballerina/uuid;

configurable int serviceAPort = ?;
configurable string intermediaryBaseUrl = ?;

final http:Client intermediaryClient = check new (intermediaryBaseUrl);

listener http:Listener serviceAListener = new (serviceAPort);

service / on serviceAListener {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(http:Request request) returns http:Response {
        json|error payloadJson = request.getJsonPayload();
        if payloadJson is error {
            return badRequest();
        }

        ServiceAInput|error validated = payloadJson.cloneWithType();
        if validated is error {
            return badRequest();
        }

        map<json>|error payloadMap = payloadJson.cloneWithType();
        if payloadMap is error {
            return badRequest();
        }

        boolean hasMessageId = payloadMap.hasKey("messageId");
        boolean hasDeliveryAddress = payloadMap.hasKey("deliveryAddress");
        if hasMessageId || hasDeliveryAddress {
            return badRequest();
        }

        string userId = validated.userId;
        string userName = validated.userName;
        UserAddress userAddress = validated.userAddress;
        if !isNonEmpty(value = userId) || !isNonEmpty(value = userName) || !isValidAddress(address = userAddress) {
            return badRequest();
        }

        string messageId = "message-" + uuid:createType4AsString();

        error? stored = storeClaim(messageId = messageId, userId = userId);
        if stored is error {
            return serverError();
        }

        map<json> outbound = payloadMap.clone();
        _ = outbound.remove("userId");
        outbound["messageId"] = messageId;

        http:Response|error downstream = intermediaryClient->post(path = "/claimed-messages", message = outbound);
        if downstream is error {
            return badGateway();
        }

        int statusCode = downstream.statusCode;
        if statusCode >= 200 && statusCode < 300 {
            return accepted();
        }
        return downstream;
    }
}
