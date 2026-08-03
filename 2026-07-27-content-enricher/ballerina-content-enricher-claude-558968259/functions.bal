import ballerina/http;

// Builds a bare http:Response carrying only a status code and no body.
isolated function statusResponse(int statusCode) returns http:Response {
    http:Response res = new;
    res.statusCode = statusCode;
    return res;
}

// Returns true if the given open-record value contains the named field.
isolated function hasField(map<anydata> value, string 'field) returns boolean {
    return value.hasKey('field);
}
