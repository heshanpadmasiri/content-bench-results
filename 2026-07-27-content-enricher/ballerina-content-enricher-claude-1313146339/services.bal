import ballerina/http;
import ballerina/sql;

service / on new http:Listener(servicePort) {

    // Readiness/liveness probe.
    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    // Content Enricher: validates the request, looks up the user's address
    // in PostgreSQL, adds it to the message and forwards the enriched
    // message to the downstream endpoint.
    resource function post messages(MessageInput message) returns http:Response {
        // Reject requests that already carry an address (top-level or nested).
        anydata topLevelAddress = message["address"];
        anydata nestedAddress = message.user["address"];
        if topLevelAddress !is () || nestedAddress !is () {
            return buildResponse(http:STATUS_BAD_REQUEST,
                {message: "Request must not contain an 'address' field"});
        }

        // Reject an empty user id.
        string userId = message.user.id;
        if userId.trim().length() == 0 {
            return buildResponse(http:STATUS_BAD_REQUEST,
                {message: "Field 'user.id' must be a non-empty string"});
        }

        // Look up the address for this user.
        sql:ParameterizedQuery query = `SELECT street, city, state, postal_code, country
            FROM user_addresses WHERE user_id = ${userId}`;
        AddressRow|sql:Error row = dbClient->queryRow(query);

        if row is sql:NoRowsError {
            return buildResponse(http:STATUS_NOT_FOUND,
                {message: "No address found for the given user"});
        }
        if row is sql:Error {
            return buildResponse(http:STATUS_SERVICE_UNAVAILABLE,
                {message: "Address lookup failed"});
        }

        Address address = {
            street: row.street,
            city: row.city,
            state: row.state,
            postalCode: row.postal_code,
            country: row.country
        };

        // Build the enriched message.
        map<json>|error enriched = enrichMessage(message, address);
        if enriched is error {
            return buildResponse(http:STATUS_INTERNAL_SERVER_ERROR,
                {message: "Failed to build enriched message"});
        }

        // Forward the enriched message downstream. Binding to http:Response
        // means 4xx/5xx are returned as responses rather than errors, so we
        // can relay them; only transport failures surface as an error.
        http:Response|error downstream = downstreamClient->post(downstreamPath, enriched);
        if downstream is error {
            return buildResponse(http:STATUS_BAD_GATEWAY,
                {message: "Failed to reach downstream endpoint"});
        }

        int statusCode = downstream.statusCode;
        if statusCode >= 200 && statusCode < 300 {
            return buildResponse(http:STATUS_ACCEPTED);
        }
        return relayResponse(downstream);
    }
}
