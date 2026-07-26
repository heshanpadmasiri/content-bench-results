import ballerina/http;
import ballerina/log;
import ballerina/uuid;

final http:Client intermediaryClient = check new (url = INTERMEDIARY_URL);

// Nested address shape. Open so extra fields are tolerated and preserved.
type UserAddress record {
    string street;
    string city;
    string state;
    string postalCode;
    string country;
};

// Inbound payload for Service A. Open so unknown top-level fields survive.
type ServiceAInput record {
    string userId;
    string userName;
    UserAddress userAddress;
};

function isNonEmpty(string value) returns boolean {
    return value.trim().length() > 0;
}

// Validate the required structure and non-empty string constraints.
function validateServiceAInput(json payload) returns boolean {
    ServiceAInput|error validated = payload.cloneWithType();
    if validated is error {
        return false;
    }
    ServiceAInput input = validated;
    UserAddress address = input.userAddress;
    return isNonEmpty(value = input.userId)
        && isNonEmpty(value = input.userName)
        && isNonEmpty(value = address.street)
        && isNonEmpty(value = address.city)
        && isNonEmpty(value = address.state)
        && isNonEmpty(value = address.postalCode)
        && isNonEmpty(value = address.country);
}

service / on new http:Listener(port = SERVICE_A_PORT) {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(@http:Payload json payload) returns http:Response {
        if !(payload is map<json>) {
            return statusResponse(statusCode = http:STATUS_BAD_REQUEST);
        }
        map<json> payloadMap = payload;

        // Reject payloads that already carry claim-check artifacts.
        if payloadMap.hasKey("messageId") || payloadMap.hasKey("deliveryAddress") {
            return statusResponse(statusCode = http:STATUS_BAD_REQUEST);
        }

        boolean valid = validateServiceAInput(payload = payload);
        if !valid {
            return statusResponse(statusCode = http:STATUS_BAD_REQUEST);
        }

        json userIdJson = payloadMap["userId"];
        if !(userIdJson is string) {
            return statusResponse(statusCode = http:STATUS_BAD_REQUEST);
        }
        string userId = userIdJson;

        // Opaque, unique id unrelated to the user id.
        string messageId = string `message-${uuid:createType4AsString()}`;

        error? stored = storeClaim(messageId = messageId, userId = userId);
        if stored is error {
            log:printError("failed to store claim", messageId = messageId);
            return statusResponse(statusCode = http:STATUS_INTERNAL_SERVER_ERROR);
        }

        // Swap userId for messageId, preserve every other field.
        _ = payloadMap.remove("userId");
        payloadMap["messageId"] = messageId;

        RelayResult relayed = relayPost(targetClient = intermediaryClient, path = INTERMEDIARY_PATH, body = payloadMap);
        return relayed.response;
    }
}
