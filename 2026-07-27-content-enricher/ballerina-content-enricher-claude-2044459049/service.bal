import ballerina/http;
import ballerina/sql;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// Fixed service port.
const int SERVICE_PORT = 58352;

// Downstream delivery endpoint configuration.
const string DOWNSTREAM_URL = "http://127.0.0.1:58354";
const string DOWNSTREAM_PATH = "/enriched-messages";

// Database connection configuration.
const string DB_HOST = "127.0.0.1";
const int DB_PORT = 58353;
const string DB_NAME = "tokenbench";
const string DB_USER = "tokenbench";
const string DB_PASSWORD = "tokenbench";

// Row shape returned from the user_addresses table.
type AddressRow record {|
    string street;
    string city;
    string state;
    string postal_code;
    string country;
|};

// Shared PostgreSQL client for the lifetime of the service.
final postgresql:Client dbClient = check new (
    host = DB_HOST,
    port = DB_PORT,
    database = DB_NAME,
    username = DB_USER,
    password = DB_PASSWORD
);

// Shared HTTP client for downstream delivery.
final http:Client downstreamClient = check new (DOWNSTREAM_URL);

service / on new http:Listener(SERVICE_PORT) {

    // Liveness/readiness probe.
    resource function get health() returns http:Ok {
        return {body: {status: "ok"}};
    }

    // Content Enricher: validate -> look up address -> enrich -> forward.
    resource function post messages(http:Request req) returns http:Response|error {
        // Reject malformed JSON with 400.
        json|error payload = req.getJsonPayload();
        if payload is error {
            return badRequest("malformed JSON body");
        }

        // The request must be a JSON object.
        if payload !is map<json> {
            return badRequest("request body must be a JSON object");
        }
        map<json> message = payload;

        // Must contain a `user` object.
        json userValue = message["user"];
        if userValue !is map<json> {
            return badRequest("missing or invalid 'user' object");
        }
        map<json> user = userValue;

        // `user.id` must be a non-empty string.
        json idValue = user["id"];
        if idValue !is string || idValue.trim().length() == 0 {
            return badRequest("missing or invalid 'user.id'");
        }
        string userId = idValue;

        // Reject requests that already carry an address (top-level or nested).
        if message.hasKey("address") {
            return badRequest("request already contains a top-level 'address'");
        }
        if user.hasKey("address") {
            return badRequest("request already contains a nested 'user.address'");
        }

        // Look up the user's address.
        sql:ParameterizedQuery query = `SELECT street, city, state, postal_code, country
            FROM user_addresses WHERE user_id = ${userId}`;
        AddressRow|sql:Error row = dbClient->queryRow(query);

        if row is sql:NoRowsError {
            return notFound("no address found for user '" + userId + "'");
        }
        if row is sql:Error {
            return serviceUnavailable("address lookup failed");
        }

        // Enrich: add the top-level `address` field, preserving all original fields.
        message["address"] = {
            "street": row.street,
            "city": row.city,
            "state": row.state,
            "postalCode": row.postal_code,
            "country": row.country
        };

        // Forward the enriched message downstream.
        http:Response|error downstream = downstreamClient->post(DOWNSTREAM_PATH, message);
        if downstream is error {
            // Downstream could not be reached.
            return badGateway("downstream endpoint unreachable");
        }

        int status = downstream.statusCode;
        if status >= 200 && status < 300 {
            // Success: return 202 with an empty body.
            http:Response accepted = new;
            accepted.statusCode = http:STATUS_ACCEPTED;
            return accepted;
        }

        // Relay any 4xx/5xx status and body from downstream.
        return downstream;
    }
}

isolated function badRequest(string message) returns http:Response {
    return errorResponse(http:STATUS_BAD_REQUEST, message);
}

isolated function notFound(string message) returns http:Response {
    return errorResponse(http:STATUS_NOT_FOUND, message);
}

isolated function serviceUnavailable(string message) returns http:Response {
    return errorResponse(http:STATUS_SERVICE_UNAVAILABLE, message);
}

isolated function badGateway(string message) returns http:Response {
    return errorResponse(http:STATUS_BAD_GATEWAY, message);
}

isolated function errorResponse(int statusCode, string message) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    response.setJsonPayload({'error: message});
    return response;
}
