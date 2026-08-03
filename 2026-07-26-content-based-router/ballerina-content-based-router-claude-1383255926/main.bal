import ballerina/http;

// Backend origins. Incoming path and query are appended when forwarding.
final http:Client ordersClient = check new ("http://127.0.0.1:64382",
    httpVersion = http:HTTP_1_1, followRedirects = {enabled: false});
final http:Client invoicesClient = check new ("http://127.0.0.1:64383",
    httpVersion = http:HTTP_1_1, followRedirects = {enabled: false});

// Hop-by-hop headers that must not be forwarded end-to-end. `Host` and
// `Content-Length` are managed by the HTTP client/listener and are stripped too.
final readonly & string[] HOP_BY_HOP = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length"
];

service / on new http:Listener(64381) {

    resource function get health() returns http:Ok {
        return http:OK;
    }

    resource function post messages(http:Request req) returns http:Response|error {
        // Read the raw body exactly as received so it can be relayed verbatim.
        byte[] body = [];
        byte[]|error rawBody = req.getBinaryPayload();
        if rawBody is byte[] {
            body = rawBody;
        }

        // Validate the body against the input schema WITHOUT contacting a backend.
        http:Client? target = selectBackend(body);
        if target is () {
            http:Response bad = new;
            bad.statusCode = 400;
            return bad;
        }

        // The raw body read above is cached on the request entity, so `forward`
        // resends it as-is. Do NOT re-set the payload here: setBinaryPayload
        // would re-serialize (normalize) the Content-Type. Only strip the
        // hop-by-hop / managed headers before forwarding.
        stripRequestHeaders(req);

        // Forward preserving method, path, query, body and end-to-end headers.
        http:Response backendResponse = check target->forward(req.rawPath, req);
        return relay(backendResponse);
    }
}

// Returns the backend client for a valid request, or () when the request does
// not satisfy the schema (invalid JSON, not an object, or bad messageType).
isolated function selectBackend(byte[] body) returns http:Client? {
    string|error text = string:fromBytes(body);
    if text is error {
        return ();
    }
    json|error parsed = text.fromJsonString();
    if parsed !is map<json> {
        return ();
    }
    json messageType = parsed["messageType"];
    if messageType !is string {
        return ();
    }
    match messageType {
        "order" => {
            return ordersClient;
        }
        "invoice" => {
            return invoicesClient;
        }
    }
    return ();
}

isolated function stripRequestHeaders(http:Request req) {
    string[] connectionTokens = req.hasHeader("connection")
        ? connectionListed(checkpanic req.getHeaders("connection")) : [];
    foreach string header in req.getHeaderNames() {
        if isHopByHop(header, connectionTokens) {
            req.removeHeader(header);
        }
    }
}

// Build the client-facing response, relaying the backend status, raw body and
// end-to-end headers exactly. A fresh response is used and every end-to-end
// header is re-applied verbatim so values (e.g. `Content-Type` with its exact
// spacing) are not re-serialized/normalized by the runtime.
isolated function relay(http:Response backend) returns http:Response|error {
    string[] connectionTokens = backend.hasHeader("connection")
        ? connectionListed(check backend.getHeaders("connection")) : [];

    http:Response out = new;
    out.statusCode = backend.statusCode;

    // Set the body first: setBinaryPayload defaults Content-Type to
    // octet-stream, so any real Content-Type header is re-applied afterwards.
    byte[] respBody = check backend.getBinaryPayload();
    out.setBinaryPayload(respBody);

    foreach string header in backend.getHeaderNames() {
        if isHopByHop(header, connectionTokens) {
            continue;
        }
        string[] values = check backend.getHeaders(header);
        boolean first = true;
        foreach string value in values {
            if first {
                out.setHeader(header, value);
                first = false;
            } else {
                out.addHeader(header, value);
            }
        }
    }
    return out;
}

// Any header named in a `Connection` header is hop-by-hop and must be removed
// (RFC 7230 §6.1), e.g. `Connection: X-Backend-Hop`.
isolated function connectionListed(string[] values) returns string[] {
    string[] tokens = [];
    foreach string value in values {
        foreach string token in re `,`.split(value) {
            string trimmed = token.trim().toLowerAscii();
            if trimmed != "" {
                tokens.push(trimmed);
            }
        }
    }
    return tokens;
}

isolated function isHopByHop(string header, string[] connectionTokens) returns boolean {
    string lower = header.toLowerAscii();
    return HOP_BY_HOP.indexOf(lower) != () || connectionTokens.indexOf(lower) != ();
}
