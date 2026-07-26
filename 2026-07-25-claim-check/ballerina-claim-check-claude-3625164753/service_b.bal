import ballerina/http;
import ballerina/log;

final http:Client finalClient = check new (url = FINAL_URL);

service / on new http:Listener(port = SERVICE_B_PORT) {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(@http:Payload json payload) returns http:Response {
        if !(payload is map<json>) {
            return statusResponse(statusCode = http:STATUS_BAD_REQUEST);
        }
        map<json> payloadMap = payload;

        // A claimed message must not still carry a userId.
        if payloadMap.hasKey("userId") {
            return statusResponse(statusCode = http:STATUS_BAD_REQUEST);
        }

        json messageIdJson = payloadMap["messageId"];
        if !(messageIdJson is string) {
            return statusResponse(statusCode = http:STATUS_BAD_REQUEST);
        }
        string messageId = messageIdJson;
        if messageId.trim().length() == 0 {
            return statusResponse(statusCode = http:STATUS_BAD_REQUEST);
        }

        string?|error claim = readClaim(messageId = messageId);
        if claim is error {
            log:printError("failed to read claim", messageId = messageId);
            return statusResponse(statusCode = http:STATUS_INTERNAL_SERVER_ERROR);
        }
        if claim is () {
            return statusResponse(statusCode = http:STATUS_NOT_FOUND);
        }
        string userId = claim;

        // Restore userId in place of messageId, preserve every other field.
        _ = payloadMap.remove("messageId");
        payloadMap["userId"] = userId;

        RelayResult relayed = relayPost(targetClient = finalClient, path = FINAL_PATH, body = payloadMap);

        // Only drop the claim once the final endpoint has accepted it.
        if relayed.succeeded {
            error? deleted = deleteClaim(messageId = messageId);
            if deleted is error {
                log:printError("failed to delete claim after delivery", messageId = messageId);
            }
        }
        return relayed.response;
    }
}
