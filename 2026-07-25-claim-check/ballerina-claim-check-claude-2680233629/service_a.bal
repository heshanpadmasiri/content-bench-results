import ballerina/http;
import ballerina/uuid;
import ballerinax/redis;

// The address fields that must each be present and be a non-empty string.
final readonly & string[] REQUIRED_ADDRESS_FIELDS = ["street", "city", "state", "postalCode", "country"];

// Service A — the "check-in" side of the Claim Check pattern. It strips the
// user identity out of the incoming message, parks it in Redis under an
// opaque message id, and forwards the slimmed-down message to the
// intermediary.
service / on new http:Listener(59761) {

    resource function get health() returns http:Ok {
        return {};
    }

    resource function post messages(http:Request request) returns http:Response {
        json|error payload = request.getJsonPayload();
        if payload is error || !(payload is map<json>) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        map<json> body = payload;

        // The message must not already carry claim-check bookkeeping fields.
        if body.hasKey("messageId") || body.hasKey("deliveryAddress") {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        if !isNonEmptyString(body["userId"]) || !isNonEmptyString(body["userName"]) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        json address = body["userAddress"];
        if !(address is map<json>) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }
        foreach string addressField in REQUIRED_ADDRESS_FIELDS {
            if !isNonEmptyString(address[addressField]) {
                return statusResponse(http:STATUS_BAD_REQUEST);
            }
        }

        string userId = <string>body["userId"];

        // Generate an opaque id that is independent of the user id.
        string messageId = "msg-" + uuid:createType4AsString();

        // Park only the user id in Redis with a five-minute TTL.
        string|redis:Error stored = redisClient->setEx("claim:" + messageId, userId, CLAIM_TTL_SECONDS);
        if stored is redis:Error {
            return statusResponse(http:STATUS_INTERNAL_SERVER_ERROR);
        }

        // Build the forwarded message: drop the user id, add the message id,
        // preserve everything else exactly as received.
        map<json> forwarded = body.clone();
        _ = forwarded.remove("userId");
        forwarded["messageId"] = messageId;

        http:Response|http:ClientError downstream =
            intermediaryClient->post("/claimed-messages", forwarded);
        return toClientResponse(downstream);
    }
}
