import ballerina/http;
import ballerinax/redis;

// Service B — the "check-out" side of the Claim Check pattern. It looks the
// parked user identity back up from Redis using the message id, restores it
// onto the message, and forwards the reconstituted message to the final
// delivery endpoint. The claim is only released from Redis once delivery
// has genuinely succeeded.
service / on new http:Listener(59762) {

    resource function get health() returns http:Ok {
        return {};
    }

    resource function post messages(http:Request request) returns http:Response {
        json|error payload = request.getJsonPayload();
        if payload is error || !(payload is map<json>) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        map<json> body = payload;

        // A reconstituted message must not already carry a user id, and it
        // must reference a claim via a non-empty message id.
        if body.hasKey("userId") || !isNonEmptyString(body["messageId"]) {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        string messageId = <string>body["messageId"];
        string claimKey = "claim:" + messageId;

        string|redis:Error? claim = redisClient->get(claimKey);
        if claim is redis:Error {
            return statusResponse(http:STATUS_INTERNAL_SERVER_ERROR);
        }
        if claim is () {
            return statusResponse(http:STATUS_NOT_FOUND);
        }

        // Rebuild the message: drop the message id, restore the user id,
        // preserve everything else exactly as received.
        map<json> forwarded = body.clone();
        _ = forwarded.remove("messageId");
        forwarded["userId"] = claim;

        http:Response|http:ClientError downstream =
            finalClient->post("/deliveries", forwarded);

        if downstream is http:ClientError {
            return statusResponse(http:STATUS_BAD_GATEWAY);
        }

        if isSuccessStatus(downstream.statusCode) {
            // Delivery succeeded — release the claim. If the delete itself
            // fails the message was still delivered, so we still report 202.
            int|redis:Error deleted = redisClient->del([claimKey]);
            if deleted is redis:Error {
                // Best effort: the claim's TTL will eventually clean it up.
            }
            return statusResponse(http:STATUS_ACCEPTED);
        }

        // Delivery failed downstream — keep the claim so it can be retried
        // and relay the exact status/body back to the caller.
        return relayResponse(downstream);
    }
}
