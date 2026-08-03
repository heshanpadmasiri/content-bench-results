import ballerina/http;
import ballerina/sql;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// Fixed configuration for the backends owned by the benchmark.
const string DB_HOST = "127.0.0.1";
const int DB_PORT = 58587;
const string DB_NAME = "tokenbench";
const string DB_USER = "tokenbench";
const string DB_PASSWORD = "tokenbench";

const string DOWNSTREAM_URL = "http://127.0.0.1:58588";
const string DOWNSTREAM_PATH = "/enriched-messages";

// Shared database client.
final postgresql:Client dbClient = check new (
    host = DB_HOST,
    port = DB_PORT,
    database = DB_NAME,
    username = DB_USER,
    password = DB_PASSWORD
);

// Downstream HTTP client.
final http:Client downstreamClient = check new (DOWNSTREAM_URL);

// Row shape returned from the user_addresses table.
type AddressRow record {|
    string street;
    string city;
    string state;
    string postal_code;
    string country;
|};

service on new http:Listener(58586) {

    resource function get health() returns http:Ok {
        return {body: {status: "UP"}};
    }

    resource function post messages(http:Request req) returns http:Response|error {
        // 1. Parse the JSON body; reject malformed JSON.
        json|error parsed = req.getJsonPayload();
        if parsed is error {
            return badRequest("Malformed JSON request body.");
        }

        // Must be a JSON object.
        if parsed !is map<json> {
            return badRequest("Request body must be a JSON object.");
        }
        map<json> message = parsed;

        // 2. Reject if a top-level `address` field already exists.
        if message.hasKey("address") {
            return badRequest("Request already contains a top-level 'address' field.");
        }

        // 3. Validate the `user` object and its `id`.
        json userField = message["user"];
        if userField !is map<json> {
            return badRequest("Missing or invalid 'user' object.");
        }
        map<json> user = userField;

        // Reject if a nested `user.address` field already exists.
        if user.hasKey("address") {
            return badRequest("Request already contains a nested 'user.address' field.");
        }

        json idField = user["id"];
        if idField !is string || idField.trim().length() == 0 {
            return badRequest("Missing or invalid 'user.id'.");
        }
        string userId = idField;

        // 4. Look up the address in the database.
        AddressRow|sql:Error row = dbClient->queryRow(
            `SELECT street, city, state, postal_code, country
             FROM user_addresses WHERE user_id = ${userId}`);

        if row is sql:NoRowsError {
            return statusResponse(http:STATUS_NOT_FOUND, "No address found for user.");
        }
        if row is sql:Error {
            return statusResponse(http:STATUS_SERVICE_UNAVAILABLE, "Database lookup failed.");
        }

        // 5. Enrich the message with a top-level `address` field.
        message["address"] = {
            street: row.street,
            city: row.city,
            state: row.state,
            postalCode: row.postal_code,
            country: row.country
        };

        // 6. Forward the enriched message downstream.
        http:Response|error downstream = downstreamClient->post(DOWNSTREAM_PATH, message);
        if downstream is error {
            return statusResponse(http:STATUS_BAD_GATEWAY, "Downstream endpoint unreachable.");
        }

        int status = downstream.statusCode;
        if status >= 200 && status < 300 {
            http:Response accepted = new;
            accepted.statusCode = http:STATUS_ACCEPTED;
            return accepted;
        }

        // Relay the downstream 4xx/5xx status and body.
        http:Response relayed = new;
        relayed.statusCode = status;
        byte[]|error payload = downstream.getBinaryPayload();
        if payload is byte[] {
            string contentType = downstream.getContentType();
            relayed.setBinaryPayload(payload, contentType.length() > 0 ? contentType : "application/octet-stream");
        }
        return relayed;
    }
}

function badRequest(string message) returns http:Response {
    return statusResponse(http:STATUS_BAD_REQUEST, message);
}

function statusResponse(int statusCode, string message) returns http:Response {
    http:Response res = new;
    res.statusCode = statusCode;
    res.setJsonPayload({message: message});
    return res;
}
