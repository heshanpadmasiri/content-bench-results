import ballerina/http;
import ballerina/sql;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

const int servicePort = 59083;

const string dbHost = "127.0.0.1";
const int dbPort = 59084;
const string dbName = "tokenbench";
const string dbUser = "tokenbench";
const string dbPassword = "tokenbench";

const string downstreamBaseUrl = "http://127.0.0.1:59085";
const string downstreamPath = "/enriched-messages";

final postgresql:Client dbClient = check new (
    host = dbHost,
    port = dbPort,
    username = dbUser,
    password = dbPassword,
    database = dbName
);

final http:Client downstreamClient = check new (downstreamBaseUrl);

type IncomingUser record {
    string id;
};

type IncomingMessage record {
    IncomingUser user;
};

type AddressRow record {|
    string street;
    string city;
    string state;
    string postal_code;
    string country;
|};

type Address record {|
    string street;
    string city;
    string state;
    string postalCode;
    string country;
|};

service / on new http:Listener(servicePort) {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(@http:Payload json payload) returns http:Response {
        IncomingMessage|error incoming = payload.cloneWithType(IncomingMessage);
        if incoming is error {
            return buildResponse(statusCode = 400, reason = "invalid request payload");
        }

        string userId = incoming.user.id;
        if userId.trim().length() == 0 {
            return buildResponse(statusCode = 400, reason = "user.id must be a non-empty string");
        }

        anydata topLevelAddress = incoming["address"];
        if topLevelAddress !is () {
            return buildResponse(statusCode = 400, reason = "address must not be present");
        }

        anydata nestedAddress = incoming.user["address"];
        if nestedAddress !is () {
            return buildResponse(statusCode = 400, reason = "user.address must not be present");
        }

        sql:ParameterizedQuery lookupQuery = `SELECT street, city, state, postal_code, country
            FROM user_addresses WHERE user_id = ${userId}`;
        AddressRow|sql:Error row = dbClient->queryRow(lookupQuery);
        if row is sql:NoRowsError {
            return buildResponse(statusCode = 404, reason = "address not found");
        }
        if row is sql:Error {
            return buildResponse(statusCode = 503, reason = "address lookup failed");
        }

        Address enrichedAddress = {
            street: row.street,
            city: row.city,
            state: row.state,
            postalCode: row.postal_code,
            country: row.country
        };
        incoming["address"] = enrichedAddress;

        json enrichedBody = incoming.toJson();
        http:Response|error downstreamResponse = downstreamClient->post(downstreamPath, message = enrichedBody);
        if downstreamResponse is error {
            return buildResponse(statusCode = 502, reason = "downstream unreachable");
        }

        int downstreamStatus = downstreamResponse.statusCode;
        if downstreamStatus >= 200 && downstreamStatus < 300 {
            http:Response acceptedResponse = new;
            acceptedResponse.statusCode = 202;
            return acceptedResponse;
        }

        return downstreamResponse;
    }
}

function buildResponse(int statusCode, string reason) returns http:Response {
    http:Response response = new;
    response.statusCode = statusCode;
    response.setPayload({message: reason});
    return response;
}
