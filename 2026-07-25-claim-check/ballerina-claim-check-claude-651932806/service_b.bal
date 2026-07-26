import ballerina/http;

configurable int serviceBPort = ?;
configurable string finalBaseUrl = ?;

final http:Client finalClient = check new (finalBaseUrl);

listener http:Listener serviceBListener = new (serviceBPort);

service / on serviceBListener {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(http:Request request) returns http:Response {
        json|error payloadJson = request.getJsonPayload();
        if payloadJson is error {
            return badRequest();
        }

        ServiceBInput|error validated = payloadJson.cloneWithType();
        if validated is error {
            return badRequest();
        }

        map<json>|error payloadMap = payloadJson.cloneWithType();
        if payloadMap is error {
            return badRequest();
        }

        boolean hasUserId = payloadMap.hasKey("userId");
        if hasUserId {
            return badRequest();
        }

        string messageId = validated.messageId;
        if !isNonEmpty(value = messageId) {
            return badRequest();
        }

        string?|error claimValue = readClaim(messageId = messageId);
        if claimValue is error {
            return serverError();
        }
        if claimValue is () {
            return notFound();
        }
        string userId = claimValue;

        map<json> outbound = payloadMap.clone();
        _ = outbound.remove("messageId");
        outbound["userId"] = userId;

        http:Response|error downstream = finalClient->post(path = "/deliveries", message = outbound);
        if downstream is error {
            return badGateway();
        }

        int statusCode = downstream.statusCode;
        if statusCode >= 200 && statusCode < 300 {
            error? deleted = deleteClaim(messageId = messageId);
            if deleted is error {
                return accepted();
            }
            return accepted();
        }
        return downstream;
    }
}
