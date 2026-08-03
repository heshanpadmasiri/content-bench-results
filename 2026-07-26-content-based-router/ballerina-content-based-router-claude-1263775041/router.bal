import ballerina/http;
import ballerina/lang.value as value;

const int routerPort = 59166;
const string ordersOrigin = "http://127.0.0.1:48401";
const string invoicesOrigin = "http://127.0.0.1:59168";

// Standard hop-by-hop headers plus Host/Content-Length are never relayed.
final readonly & string[] excludedHeaders = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length"
];

enum MessageType {
    ORDER = "order",
    INVOICE = "invoice"
}

// Loosely-specified inbound payload: only messageType is constrained,
// any additional properties are tolerated.
type InboundMessage record {
    MessageType messageType;
};

// Pin to HTTP/1.1 so the client does not inject h2c upgrade headers
// (Upgrade, HTTP2-Settings, extra Connection) into the forwarded request.
final http:Client ordersClient = check new (ordersOrigin, httpVersion = http:HTTP_1_1);
final http:Client invoicesClient = check new (invoicesOrigin, httpVersion = http:HTTP_1_1);

service on new http:Listener(routerPort) {

    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    resource function post messages(http:Request inboundReq) returns http:Response|http:BadRequest {
        byte[]|error rawBody = inboundReq.getBinaryPayload();
        if rawBody is error {
            return <http:BadRequest>{};
        }

        string|error bodyText = string:fromBytes(rawBody);
        if bodyText is error {
            return <http:BadRequest>{};
        }

        InboundMessage|error parsed = value:fromJsonStringWithType(bodyText);
        if parsed is error {
            return <http:BadRequest>{};
        }

        MessageType routedType = parsed.messageType;
        http:Client targetClient = routedType == ORDER ? ordersClient : invoicesClient;

        http:Request outboundReq = buildOutboundRequest(inboundReq, rawBody);
        string forwardPath = inboundReq.rawPath;

        http:Response|error backendResp = targetClient->post(forwardPath, message = outboundReq);
        if backendResp is error {
            http:Response failureResp = new;
            failureResp.statusCode = http:STATUS_BAD_GATEWAY;
            return failureResp;
        }

        relayResponseHeaders(backendResp);
        return backendResp;
    }
}

// Rebuild the outbound request preserving the raw body, content type, and
// end-to-end headers while dropping hop-by-hop (static + Connection-listed),
// Host, and Content-Length.
function buildOutboundRequest(http:Request inboundReq, byte[] rawBody) returns http:Request {
    http:Request outboundReq = new;
    // Set the raw body only; the octet-stream default content type is replaced
    // below by the client's own Content-Type (forwarded as a plain header so its
    // exact "type/subtype; param=value" spacing survives).
    outboundReq.setBinaryPayload(rawBody);

    string[] connectionListed = [];
    if inboundReq.hasHeader("Connection") {
        string|error connectionValue = inboundReq.getHeader("Connection");
        if connectionValue is string {
            connectionListed = splitTrimLower(connectionValue, ",");
        }
    }

    boolean contentTypeForwarded = false;
    string[] headerNames = inboundReq.getHeaderNames();
    foreach string headerName in headerNames {
        string lowerName = headerName.toLowerAscii();
        if excludedHeaders.indexOf(lowerName) is int {
            continue;
        }
        if connectionListed.indexOf(lowerName) is int {
            continue;
        }
        if lowerName == "content-type" {
            string|error contentTypeValue = inboundReq.getHeader(headerName);
            if contentTypeValue is string {
                outboundReq.setHeader("Content-Type", canonicalizeContentType(contentTypeValue));
                contentTypeForwarded = true;
            }
            continue;
        }
        string[]|error headerValues = inboundReq.getHeaders(headerName);
        if headerValues is string[] {
            foreach string headerValue in headerValues {
                outboundReq.addHeader(headerName, headerValue);
            }
        }
    }

    // Client sent no Content-Type: drop the octet-stream default rather than
    // fabricate one that was never in the incoming request.
    if !contentTypeForwarded && outboundReq.hasHeader("Content-Type") {
        outboundReq.removeHeader("Content-Type");
    }
    return outboundReq;
}

// Strip hop-by-hop headers (both the static set and any listed in the backend's
// Connection header, e.g. "Connection: X-Backend-Hop"), then re-set Content-Type
// to its canonical form. Ballerina may drop the space after the semicolon when it
// reconstructs Content-Type from the parsed media type; re-emitting the canonical
// "type/subtype; param=value" form restores the byte-exact header the backend sent.
function relayResponseHeaders(http:Response backendResp) {
    string[] connectionListed = [];
    if backendResp.hasHeader("Connection") {
        string|error connectionValue = backendResp.getHeader("Connection");
        if connectionValue is string {
            connectionListed = splitTrimLower(connectionValue, ",");
        }
    }

    foreach string headerName in excludedHeaders {
        if backendResp.hasHeader(headerName) {
            backendResp.removeHeader(headerName);
        }
    }
    foreach string headerName in connectionListed {
        if headerName != "" && backendResp.hasHeader(headerName) {
            backendResp.removeHeader(headerName);
        }
    }

    if backendResp.hasHeader("Content-Type") {
        string|error rawContentType = backendResp.getHeader("Content-Type");
        if rawContentType is string {
            string canonicalContentType = canonicalizeContentType(rawContentType);
            backendResp.setHeader("Content-Type", canonicalContentType);
        }
    }
}

// Canonicalize a media type to "type/subtype; param=value; ..." form: split on
// ';', trim each segment, and rejoin with "; ". Idempotent for already-canonical
// values; adds the missing space for "type/subtype;param=value".
function canonicalizeContentType(string contentTypeValue) returns string {
    string[] segments = splitTrim(contentTypeValue, ";");
    string joined = "";
    int index = 0;
    foreach string segment in segments {
        if index == 0 {
            joined = segment;
        } else {
            joined = joined + "; " + segment;
        }
        index += 1;
    }
    return joined;
}

// Split on a single-character delimiter and trim each part.
function splitTrim(string value, string:Char delimiter) returns string[] {
    string[] parts = [];
    string current = "";
    foreach string:Char ch in value {
        if ch == delimiter {
            parts.push(current.trim());
            current = "";
        } else {
            current = current + ch;
        }
    }
    parts.push(current.trim());
    return parts;
}

// Split on a single-character delimiter, trim, and lowercase each part
// (for case-insensitive header-name matching).
function splitTrimLower(string value, string:Char delimiter) returns string[] {
    string[] parts = splitTrim(value, delimiter);
    string[] loweredParts = [];
    foreach string part in parts {
        loweredParts.push(part.toLowerAscii());
    }
    return loweredParts;
}
