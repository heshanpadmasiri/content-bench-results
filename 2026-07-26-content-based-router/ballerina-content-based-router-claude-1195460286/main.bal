import ballerina/http;

const int servicePort = 61723;
const string ordersHost = "127.0.0.1";
const int ordersPort = 61724;
const string invoicesHost = "127.0.0.1";
const int invoicesPort = 61725;

// Open record so unknown fields in the inbound payload are tolerated while
// still enforcing that a string `messageType` is present.
type MessageEnvelope record {
    string messageType;
};

service / on new http:Listener(servicePort) {

    resource function get health() returns http:Ok {
        return {};
    }

    resource function post messages(http:Request inboundRequest)
            returns http:Response|http:BadRequest {

        byte[]|error rawBody = inboundRequest.getBinaryPayload();
        if rawBody is error {
            return <http:BadRequest>{body: {message: "invalid request body"}};
        }

        string|error bodyText = string:fromBytes(rawBody);
        if bodyText is error {
            return <http:BadRequest>{body: {message: "invalid request body"}};
        }

        json|error parsedJson = bodyText.fromJsonString();
        if parsedJson is error {
            return <http:BadRequest>{body: {message: "invalid JSON"}};
        }

        MessageEnvelope|error envelope = parsedJson.cloneWithType();
        if envelope is error {
            return <http:BadRequest>{body: {message: "schema validation failed"}};
        }

        string messageType = envelope.messageType;
        string targetHost;
        int targetPort;
        if messageType == "order" {
            targetHost = ordersHost;
            targetPort = ordersPort;
        } else if messageType == "invoice" {
            targetHost = invoicesHost;
            targetPort = invoicesPort;
        } else {
            return <http:BadRequest>{body: {message: "unsupported messageType"}};
        }

        http:Response|error backendResponse =
            forwardRequest(targetHost, targetPort, inboundRequest, rawBody);
        if backendResponse is error {
            http:Response gatewayError = new;
            gatewayError.statusCode = 502;
            gatewayError.setJsonPayload({message: "backend unavailable"});
            return gatewayError;
        }
        return backendResponse;
    }
}
