import ballerina/http;

type MessageType "order"|"invoice";

type MessageEnvelope record {
    MessageType messageType;
};

const string ordersHost = "127.0.0.1";
const int ordersPort = 60203;
const string invoicesHost = "127.0.0.1";
const int invoicesPort = 60204;

listener http:Listener routerListener = new (60202);

service / on routerListener {

    resource function get health() returns http:Ok {
        return {body: {status: "ready"}};
    }

    resource function post messages(http:Request inboundRequest) returns http:Response|http:BadRequest {
        byte[]|error rawBody = inboundRequest.getBinaryPayload();
        if rawBody is error {
            return <http:BadRequest>{body: {message: "invalid request body"}};
        }

        string|error bodyText = string:fromBytes(rawBody);
        if bodyText is error {
            return <http:BadRequest>{body: {message: "invalid request body"}};
        }

        json|error bodyJson = bodyText.fromJsonString();
        if bodyJson is error {
            return <http:BadRequest>{body: {message: "invalid JSON"}};
        }

        MessageEnvelope|error envelope = bodyJson.cloneWithType();
        if envelope is error {
            return <http:BadRequest>{body: {message: "does not satisfy schema"}};
        }

        MessageType messageType = envelope.messageType;
        string targetHost = messageType == "order" ? ordersHost : invoicesHost;
        int targetPort = messageType == "order" ? ordersPort : invoicesPort;

        http:Response|error backendResponse = forwardToBackend(
            host = targetHost,
            port = targetPort,
            inboundRequest = inboundRequest,
            rawBody = rawBody);

        if backendResponse is error {
            http:Response errorResponse = new;
            errorResponse.statusCode = 502;
            errorResponse.setJsonPayload({message: "backend request failed"});
            return errorResponse;
        }

        return backendResponse;
    }
}
