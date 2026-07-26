import ballerina/http;
import ballerina/log;
import ballerina/uuid;
import ballerinax/redis;

// Address block for Service A input. Open so unknown fields are preserved.
type UserAddress record {|
    string street;
    string city;
    string state;
    string postalCode;
    string country;
    anydata...;
|};

// Inbound payload for Service A. Open so additional fields are preserved and
// forwarded unchanged.
type InboundMessageA record {|
    string userId;
    string userName;
    UserAddress userAddress;
    anydata...;
|};

listener http:Listener serviceAListener = new (serviceAPort);

service / on serviceAListener {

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

        // Reject input that is already claim-checked.
        boolean hasMessageId = objectPayload.hasKey("messageId");
        boolean hasDeliveryAddress = objectPayload.hasKey("deliveryAddress");
        if hasMessageId || hasDeliveryAddress {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        // Structural and type validation of the required fields.
        InboundMessageA|error inbound = payload.cloneWithType();
        if inbound is error {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }
        InboundMessageA message = inbound;

        // Non-empty validation.
        UserAddress address = message.userAddress;
        boolean valid = isNonEmpty(message.userId) && isNonEmpty(message.userName)
            && isNonEmpty(address.street) && isNonEmpty(address.city)
            && isNonEmpty(address.state) && isNonEmpty(address.postalCode)
            && isNonEmpty(address.country);
        if !valid {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        string userId = message.userId;

        // 1. Generate an opaque message ID not derived from the user ID.
        string generatedId = "message-" + uuid:createType4AsString();
        string claimKey = claimKeyPrefix + generatedId;

        // 2. Store only the original userId under claim:<messageId> with a 5-minute TTL.
        string|redis:Error setResult = redisClient->setEx(key = claimKey, value = userId, expirationTime = claimTtlSeconds);
        if setResult is redis:Error {
            log:printError("failed to store claim in redis", 'error = setResult);
            return statusResponse(http:STATUS_INTERNAL_SERVER_ERROR);
        }

        // 3. Remove userId, add messageId, preserve every other field.
        map<json> forwarded = {};
        foreach string fieldKey in objectPayload.keys() {
            if fieldKey != "userId" {
                json fieldValue = objectPayload.get(fieldKey);
                forwarded[fieldKey] = fieldValue;
            }
        }
        forwarded["messageId"] = generatedId;

        // 4. Forward the claimed message to the intermediary (without userId).
        http:Response|error downstream = intermediaryClient->post(path = "/claimed-messages", message = forwarded);
        if downstream is error {
            log:printError("intermediary unreachable", 'error = downstream);
            return statusResponse(http:STATUS_BAD_GATEWAY);
        }
        return relayDownstream(downstream);
    }
}
