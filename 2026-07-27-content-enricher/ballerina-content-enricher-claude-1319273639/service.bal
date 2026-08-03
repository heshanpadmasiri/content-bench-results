import ballerina/http;
import ballerina/sql;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// PostgreSQL connection details (owned by the benchmark, already running).
const string DB_HOST = "127.0.0.1";
const int DB_PORT = 58477;
const string DB_NAME = "tokenbench";
const string DB_USER = "tokenbench";
const string DB_PASSWORD = "tokenbench";

// Downstream endpoint to forward enriched messages to.
const string DOWNSTREAM_URL = "http://127.0.0.1:58478";
const string DOWNSTREAM_PATH = "/enriched-messages";

final postgresql:Client dbClient = check new (
    host = DB_HOST,
    username = DB_USER,
    password = DB_PASSWORD,
    database = DB_NAME,
    port = DB_PORT
);

final http:Client downstreamClient = check new (DOWNSTREAM_URL);

// Row shape for the user_addresses table.
type AddressRow record {|
    string street;
    string city;
    string state;
    string postal_code;
    string country;
|};

service on new http:Listener(58476) {

    // Health check endpoint.
    resource function get health() returns http:Ok {
        return {body: {status: "ok"}};
    }

    // Content Enricher: enrich the incoming message with the user's address
    // and forward it downstream.
    resource function post messages(http:Request request) returns http:Response|error {
        // Parse the JSON body. Reject malformed JSON with 400.
        json|error payloadResult = request.getJsonPayload();
        if payloadResult is error {
            return badRequest("Malformed JSON payload");
        }
        json payload = payloadResult;

        // The top-level body must be a JSON object.
        if payload !is map<json> {
            return badRequest("Request body must be a JSON object");
        }
        map<json> message = payload;

        // Reject requests that already carry a top-level `address` field.
        if message.hasKey("address") {
            return badRequest("Request already contains a top-level 'address' field");
        }

        // Validate the `user` object and its `id`.
        json userField = message["user"];
        if userField !is map<json> {
            return badRequest("Request must contain a 'user' object");
        }
        map<json> user = userField;

        // Reject requests that already carry a nested `user.address` field.
        if user.hasKey("address") {
            return badRequest("Request already contains a nested 'user.address' field");
        }

        json idField = user["id"];
        if idField !is string || idField.trim().length() == 0 {
            return badRequest("Request must contain a non-empty string 'user.id'");
        }
        string userId = idField;

        // Look up the address for the user.
        AddressRow|sql:Error|() lookup = lookupAddress(userId);
        if lookup is sql:Error {
            return serviceUnavailable("Database lookup failed");
        }
        if lookup is () {
            return notFound("No address found for the given user");
        }
        AddressRow row = lookup;

        // Enrich the message with the resolved address, preserving all
        // original fields and values.
        message["address"] = {
            "street": row.street,
            "city": row.city,
            "state": row.state,
            "postalCode": row.postal_code,
            "country": row.country
        };

        // Forward the enriched message downstream.
        return forwardDownstream(message);
    }
}

function lookupAddress(string userId) returns AddressRow|sql:Error|() {
    sql:ParameterizedQuery query = `SELECT street, city, state, postal_code, country
        FROM user_addresses WHERE user_id = ${userId}`;
    AddressRow|sql:Error result = dbClient->queryRow(query);
    if result is sql:NoRowsError {
        return ();
    }
    return result;
}

function forwardDownstream(map<json> enriched) returns http:Response|error {
    http:Response|error response = downstreamClient->post(DOWNSTREAM_PATH, enriched);
    if response is error {
        // Downstream could not be reached.
        return statusOnly(http:STATUS_BAD_GATEWAY);
    }

    int status = response.statusCode;
    if status >= 200 && status < 300 {
        // Downstream accepted the message.
        return statusOnly(http:STATUS_ACCEPTED);
    }

    // Relay the downstream 4xx/5xx status and body.
    http:Response relayed = new;
    relayed.statusCode = status;
    json|error body = response.getJsonPayload();
    if body is json {
        relayed.setJsonPayload(body);
    } else {
        string|error textBody = response.getTextPayload();
        if textBody is string {
            relayed.setTextPayload(textBody);
        }
    }
    return relayed;
}

function badRequest(string message) returns http:Response {
    return jsonError(http:STATUS_BAD_REQUEST, message);
}

function notFound(string message) returns http:Response {
    return jsonError(http:STATUS_NOT_FOUND, message);
}

function serviceUnavailable(string message) returns http:Response {
    return jsonError(http:STATUS_SERVICE_UNAVAILABLE, message);
}

function jsonError(int statusCode, string message) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    response.setJsonPayload({'error: message});
    return response;
}

function statusOnly(int statusCode) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    return response;
}
