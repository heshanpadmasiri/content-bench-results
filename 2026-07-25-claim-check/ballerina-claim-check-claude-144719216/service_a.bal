import ballerina/http;
import ballerina/log;
import ballerina/uuid;

listener http:Listener serviceAListener = new (50555);

service / on serviceAListener {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(http:Request request)
            returns http:Accepted|http:BadRequest|http:InternalServerError|http:BadGateway|http:Response {

        json|error payloadResult = request.getJsonPayload();
        if payloadResult is error {
            return <http:BadRequest>{};
        }
        json payload = payloadResult;
        if payload !is map<json> {
            return <http:BadRequest>{};
        }
        map<json> payloadMap = payload;

        // Must not already carry Service B / intermediary fields.
        if payloadMap.hasKey("messageId") || payloadMap.hasKey("deliveryAddress") {
            return <http:BadRequest>{};
        }

        // Structural + type validation via typed record.
        IncomingMessage|error validated = payload.cloneWithType();
        if validated is error {
            return <http:BadRequest>{};
        }
        IncomingMessage message = validated;

        string userId = message.userId;
        string userName = message.userName;
        UserAddress address = message.userAddress;
        if userId.trim() == "" || userName.trim() == "" {
            return <http:BadRequest>{};
        }
        if address.street.trim() == "" || address.city.trim() == "" || address.state.trim() == ""
                || address.postalCode.trim() == "" || address.country.trim() == "" {
            return <http:BadRequest>{};
        }

        // Opaque id, not derived from or equal to the user id.
        string messageId = "message-" + uuid:createType4AsString();

        // Store only the userId under claim:<messageId> with a 5-minute TTL.
        string|error setResult = redisClient->setEx(string `claim:${messageId}`, userId, claimTtlSeconds);
        if setResult is error {
            log:printError("failed to store claim in redis", messageId = messageId);
            return <http:InternalServerError>{};
        }

        // Forward everything except userId, plus the new messageId.
        map<json> forwardBody = payloadMap.clone();
        _ = forwardBody.remove("userId");
        forwardBody["messageId"] = messageId;

        http:Response|error downstream = intermediaryClient->post("/claimed-messages", message = forwardBody);
        return relayDownstream(downstream);
    }
}
