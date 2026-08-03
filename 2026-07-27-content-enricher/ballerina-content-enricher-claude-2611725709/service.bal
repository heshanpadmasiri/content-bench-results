import ballerina/http;
import ballerina/sql;

const string enrichedMessagesPath = "/enriched-messages";

final http:Client downstreamClient = check new (downstreamBaseUrl);

listener http:Listener contentListener = new (servicePort);

service / on contentListener {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(@http:Payload json payload) returns http:Response|error {
        http:Response response = new;

        Message|error incomingMessage = payload.cloneWithType(Message);
        if incomingMessage is error {
            response.statusCode = http:STATUS_BAD_REQUEST;
            return response;
        }

        anydata? topLevelAddress = incomingMessage["address"];
        if topLevelAddress !is () {
            response.statusCode = http:STATUS_BAD_REQUEST;
            return response;
        }

        UserInfo userInfo = incomingMessage.user;
        anydata? nestedAddress = userInfo["address"];
        if nestedAddress !is () {
            response.statusCode = http:STATUS_BAD_REQUEST;
            return response;
        }

        string userId = userInfo.id;
        string trimmedId = userId.trim();
        if trimmedId.length() == 0 {
            response.statusCode = http:STATUS_BAD_REQUEST;
            return response;
        }

        AddressRow|sql:Error lookupResult = lookupAddress(userId = userId);
        if lookupResult is sql:NoRowsError {
            response.statusCode = http:STATUS_NOT_FOUND;
            return response;
        }
        if lookupResult is sql:Error {
            response.statusCode = http:STATUS_SERVICE_UNAVAILABLE;
            return response;
        }

        AddressRow addressRow = lookupResult;
        incomingMessage["address"] = addressRow;
        json enrichedMessage = incomingMessage.toJson();

        http:Response|error downstreamResponse = downstreamClient->post(enrichedMessagesPath, message = enrichedMessage);
        if downstreamResponse is error {
            response.statusCode = http:STATUS_BAD_GATEWAY;
            return response;
        }

        http:Response downstreamResult = downstreamResponse;
        int downstreamStatus = downstreamResult.statusCode;
        if downstreamStatus >= 200 && downstreamStatus < 300 {
            response.statusCode = http:STATUS_ACCEPTED;
            return response;
        }

        return downstreamResult;
    }
}
