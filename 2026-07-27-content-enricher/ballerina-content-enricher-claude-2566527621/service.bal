import ballerina/http;
import ballerina/sql;

service / on messageListener {

    resource function get health() returns http:Ok {
        return {body: "healthy"};
    }

    // Content Enricher: validate the inbound message, enrich it with the user's
    // address from PostgreSQL, then forward the complete body downstream.
    resource function post messages(@http:Payload json payload) returns http:Response {
        if payload !is map<json> {
            return buildErrorResponse(statusCode = 400, reason = "request body must be a JSON object");
        }
        map<json> message = payload;

        if message.hasKey("address") {
            return buildErrorResponse(statusCode = 400, reason = "message already contains an address field");
        }

        json userField = message["user"];
        if userField !is map<json> {
            return buildErrorResponse(statusCode = 400, reason = "user object is required");
        }
        map<json> userObject = userField;

        if userObject.hasKey("address") {
            return buildErrorResponse(statusCode = 400, reason = "user already contains an address field");
        }

        json idField = userObject["id"];
        if idField !is string {
            return buildErrorResponse(statusCode = 400, reason = "user.id must be a string");
        }
        string userId = idField;
        if userId.trim().length() == 0 {
            return buildErrorResponse(statusCode = 400, reason = "user.id must be non-empty");
        }

        sql:ParameterizedQuery lookupQuery = `SELECT street, city, state, postal_code, country
            FROM user_addresses WHERE user_id = ${userId}`;
        AddressRow|sql:Error lookupResult = dbClient->queryRow(lookupQuery);
        if lookupResult is sql:NoRowsError {
            return buildErrorResponse(statusCode = 404, reason = "no address found for user");
        }
        if lookupResult is sql:Error {
            return buildErrorResponse(statusCode = 503, reason = "address lookup failed");
        }
        AddressRow addressRow = lookupResult;

        Address enrichedAddress = {
            street: addressRow.street,
            city: addressRow.city,
            state: addressRow.state,
            postalCode: addressRow.postal_code,
            country: addressRow.country
        };
        message["address"] = enrichedAddress.toJson();

        http:Response|error downstreamResult = downstreamClient->post(path = "/enriched-messages", message = message);
        if downstreamResult is error {
            return buildErrorResponse(statusCode = 502, reason = "downstream endpoint unreachable");
        }
        http:Response downstreamResponse = downstreamResult;

        int downstreamStatus = downstreamResponse.statusCode;
        if downstreamStatus >= 200 && downstreamStatus < 300 {
            http:Response acceptedResponse = new;
            acceptedResponse.statusCode = 202;
            return acceptedResponse;
        }

        return relayResponse(sourceResponse = downstreamResponse);
    }
}

function buildErrorResponse(int statusCode, string reason) returns http:Response {
    http:Response errorResponse = new;
    errorResponse.statusCode = statusCode;
    json errorBody = {message: reason};
    errorResponse.setJsonPayload(errorBody);
    return errorResponse;
}

// Relay a downstream 4xx/5xx response, preserving its status, body and content type.
function relayResponse(http:Response sourceResponse) returns http:Response {
    http:Response relayed = new;
    relayed.statusCode = sourceResponse.statusCode;

    byte[]|error bodyBytes = sourceResponse.getBinaryPayload();
    if bodyBytes is byte[] {
        relayed.setBinaryPayload(bodyBytes);
    }

    string contentType = sourceResponse.getContentType();
    if contentType.length() > 0 {
        error? contentTypeResult = relayed.setContentType(contentType);
        if contentTypeResult is error {
            // Fall back to the default content type when the sourceResponse value is invalid.
        }
    }
    return relayed;
}
