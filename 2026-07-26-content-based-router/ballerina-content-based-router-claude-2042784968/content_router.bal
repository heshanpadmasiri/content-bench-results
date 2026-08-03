import ballerina/http;

enum MessageType {
    ORDER = "order",
    INVOICE = "invoice"
}

// Loosely-specified inbound payload: only messageType is constrained,
// all other properties are tolerated (additionalProperties: true).
type MessageEnvelope record {
    MessageType messageType;
};

service on new http:Listener(61005) {

    resource function get health() returns http:Ok {
        return {body: "ready"};
    }

    resource function post messages(http:Request inboundRequest) returns http:Response|error {
        byte[]|error rawBody = inboundRequest.getBinaryPayload();
        if rawBody is error {
            return badRequestResponse();
        }

        string|error bodyText = string:fromBytes(rawBody);
        if bodyText is error {
            return badRequestResponse();
        }

        json|error parsedBody = bodyText.fromJsonString();
        if parsedBody is error {
            return badRequestResponse();
        }

        MessageEnvelope|error envelope = parsedBody.cloneWithType();
        if envelope is error {
            return badRequestResponse();
        }

        MessageType messageType = envelope.messageType;
        int backendPort = messageType == ORDER ? 61006 : 61007;

        BackendResponse|error backendResponse = forwardOverTcp(
            backendHost = "127.0.0.1",
            backendPort = backendPort,
            inboundRequest = inboundRequest,
            requestBody = rawBody
        );
        if backendResponse is error {
            return badGatewayResponse();
        }
        return buildRelayResponse(backendResponse = backendResponse);
    }
}

function badRequestResponse() returns http:Response {
    http:Response errorResponse = new;
    errorResponse.statusCode = http:STATUS_BAD_REQUEST;
    return errorResponse;
}

function badGatewayResponse() returns http:Response {
    http:Response errorResponse = new;
    errorResponse.statusCode = http:STATUS_BAD_GATEWAY;
    return errorResponse;
}

// Relay the backend response exactly: status, body, and end-to-end headers.
// Hop-by-hop headers and Content-Length (recomputed for the relayed body) are dropped.
function buildRelayResponse(BackendResponse backendResponse) returns http:Response {
    http:Response relayResponse = new;
    relayResponse.statusCode = backendResponse.statusCode;
    relayResponse.setBinaryPayload(backendResponse.body);

    string[] responseConnectionValues = [];
    foreach HttpHeader currentHeader in backendResponse.headers {
        if currentHeader.name.toLowerAscii() == "connection" {
            responseConnectionValues.push(currentHeader.value);
        }
    }
    string[] connectionTokens = connectionTokensFromValues(connectionValues = responseConnectionValues);

    string[] appliedNames = [];
    foreach HttpHeader currentHeader in backendResponse.headers {
        string loweredName = currentHeader.name.toLowerAscii();
        if isHopByHopHeader(loweredName = loweredName) || loweredName == "content-length"
                || connectionTokens.indexOf(loweredName) != () {
            continue;
        }
        if appliedNames.indexOf(loweredName) == () {
            relayResponse.setHeader(currentHeader.name, currentHeader.value);
            appliedNames.push(loweredName);
        } else {
            relayResponse.addHeader(currentHeader.name, currentHeader.value);
        }
    }
    return relayResponse;
}
