import ballerina/http;
import ballerina/sql;

service / on new http:Listener(servicePort) {

    // Readiness probe.
    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    // Content Enricher: validate, look up the user's address, enrich the
    // message and forward it downstream.
    resource function post messages(Message message) returns http:Response {
        // Validate the user id is a non-empty string. Missing/invalid `user`
        // or `user.id` is already rejected with 400 by payload binding.
        string userId = message.user.id;
        if userId.trim().length() == 0 {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        // Reject requests that already carry an address (top-level or nested
        // under user) so we never overwrite caller-supplied data.
        if hasField(message, "address") || hasField(message.user, "address") {
            return statusResponse(http:STATUS_BAD_REQUEST);
        }

        // Look up the address for this user.
        AddressRow|sql:Error row = dbClient->queryRow(
            `SELECT street, city, state, postal_code, country
             FROM user_addresses WHERE user_id = ${userId}`);

        if row is sql:NoRowsError {
            return statusResponse(http:STATUS_NOT_FOUND);
        }
        if row is sql:Error {
            return statusResponse(http:STATUS_SERVICE_UNAVAILABLE);
        }

        // Enrich the original message with the resolved address while
        // preserving every existing field and value.
        map<json> enriched = <map<json>>message.toJson();
        enriched["address"] = {
            street: row.street,
            city: row.city,
            state: row.state,
            postalCode: row.postal_code,
            country: row.country
        };

        // Forward the enriched body downstream.
        http:Response|error downstreamResponse =
            downstreamClient->post(downstreamPath, enriched);

        if downstreamResponse is error {
            // Downstream could not be reached.
            return statusResponse(http:STATUS_BAD_GATEWAY);
        }

        int status = downstreamResponse.statusCode;
        if status >= 200 && status < 300 {
            return statusResponse(http:STATUS_ACCEPTED);
        }

        // Relay the downstream 4xx/5xx status and body as-is.
        return downstreamResponse;
    }
}
