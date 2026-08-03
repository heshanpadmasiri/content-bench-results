import ballerina/http;
import ballerina/tcp;

// Fixed router port.
const int ROUTER_PORT = 55306;

// Backend origin identified by host and port.
type Backend readonly & record {|
    string host;
    int port;
|};

final Backend ORDERS_BACKEND = {host: "127.0.0.1", port: 55307};
final Backend INVOICES_BACKEND = {host: "127.0.0.1", port: 55308};

// Allowed message types. cloneWithType validates the incoming value is one of these.
enum MessageType {
    ORDER = "order",
    INVOICE = "invoice"
}

// Open record: `messageType` is required, any additional properties are allowed.
// This mirrors the input JSON Schema (required messageType enum, additionalProperties: true).
type RoutedMessage record {
    MessageType messageType;
};

// Hop-by-hop headers plus Host/Content-Length must never be forwarded.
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

// Header names listed in a `Connection` header are hop-by-hop for that connection
// (RFC 7230) and must not be forwarded either.
isolated function connectionTokens(string? connectionValue) returns string[] {
    if connectionValue is () {
        return [];
    }
    string[] tokens = [];
    foreach string part in re `,`.split(connectionValue) {
        string token = part.trim().toLowerAscii();
        if token.length() > 0 {
            tokens.push(token);
        }
    }
    return tokens;
}

isolated function isHopByHop(string name, string[] connectionListed) returns boolean {
    string lower = name.toLowerAscii();
    return HOP_BY_HOP.indexOf(lower) != () || connectionListed.indexOf(lower) != ();
}

// Validate the raw body against the schema without contacting any backend.
// Returns the routed message type, or an error for invalid JSON / schema violations.
isolated function validate(byte[] rawBody) returns MessageType|error {
    string text = check string:fromBytes(rawBody);
    json payload = check text.fromJsonString();
    RoutedMessage message = check payload.cloneWithType();
    return message.messageType;
}

service / on new http:Listener(ROUTER_PORT) {

    isolated resource function get health() returns http:Ok {
        return {body: {status: "ok"}};
    }

    isolated resource function post messages(http:Request req) returns http:Response|http:BadRequest {
        byte[]|error rawBody = req.getBinaryPayload();
        if rawBody is error {
            return <http:BadRequest>{};
        }

        MessageType|error messageType = validate(rawBody);
        if messageType is error {
            return <http:BadRequest>{};
        }

        Backend backend = messageType == ORDER ? ORDERS_BACKEND : INVOICES_BACKEND;

        http:Response|error response = forward(backend, req, rawBody);
        if response is error {
            http:Response badGateway = new;
            badGateway.statusCode = http:STATUS_BAD_GATEWAY;
            return badGateway;
        }
        return response;
    }
}

// Forward the request to the backend origin over a raw TCP socket, so we have
// byte-exact control over the wire and never emit a Connection header. Preserves
// method, path, query, raw body and end-to-end headers; relays the response as-is.
isolated function forward(Backend backend, http:Request req, byte[] rawBody) returns http:Response|error {
    byte[] requestBytes = check buildRequestBytes(backend, req, rawBody);
    tcp:Client socket = check new (backend.host, backend.port, timeout = 30);
    http:Response|error result = exchange(socket, requestBytes);
    error? closeResult = socket->close();
    if closeResult is error {
        // Failing to close after a completed exchange is non-fatal; ignore.
    }
    return result;
}

isolated function exchange(tcp:Client socket, byte[] requestBytes) returns http:Response|error {
    check socket->writeBytes(requestBytes);
    [int, [string, string][], byte[]] raw = check readResponse(socket);
    return buildResponse(raw);
}

// Serialize the outgoing request. Host and Content-Length are regenerated for the
// target; hop-by-hop and Connection-listed headers are dropped.
isolated function buildRequestBytes(Backend backend, http:Request req, byte[] rawBody) returns byte[]|error {
    string[] connectionListed = connectionTokens(req.hasHeader("connection") ? check req.getHeader("connection") : ());

    string head = req.method + " " + req.rawPath + " HTTP/1.1\r\n";
    head += "Host: " + backend.host + ":" + backend.port.toString() + "\r\n";
    foreach string name in req.getHeaderNames() {
        if isHopByHop(name, connectionListed) {
            continue;
        }
        foreach string value in check req.getHeaders(name) {
            head += name + ": " + value + "\r\n";
        }
    }
    head += "Content-Length: " + rawBody.length().toString() + "\r\n";
    head += "\r\n";

    byte[] requestBytes = head.toBytes();
    requestBytes.push(...rawBody);
    return requestBytes;
}

// Read a full HTTP/1.1 response: status code, ordered (name, value) header pairs, and body bytes.
isolated function readResponse(tcp:Client socket) returns [int, [string, string][], byte[]]|error {
    byte[] crlfcrlf = [13, 10, 13, 10];
    byte[] buf = [];
    int headerEnd = indexOfSub(buf, crlfcrlf, 0);
    while headerEnd < 0 {
        readonly & byte[] chunk = check socket->readBytes();
        buf.push(...chunk);
        headerEnd = indexOfSub(buf, crlfcrlf, 0);
    }

    string headText = check string:fromBytes(buf.slice(0, headerEnd));
    string[] lines = splitLines(headText);

    string statusLine = lines[0];
    int? sp1 = statusLine.indexOf(" ");
    if sp1 is () {
        return error("malformed status line");
    }
    string rest = statusLine.substring(sp1 + 1);
    int? sp2 = rest.indexOf(" ");
    string codeStr = sp2 is int ? rest.substring(0, sp2) : rest;
    int status = check int:fromString(codeStr.trim());

    [string, string][] pairs = [];
    int contentLength = -1;
    boolean chunked = false;
    foreach int i in 1 ..< lines.length() {
        string line = lines[i];
        if line.length() == 0 {
            continue;
        }
        int? colon = line.indexOf(":");
        if colon is () {
            continue;
        }
        string name = line.substring(0, colon).trim();
        string value = line.substring(colon + 1).trim();
        pairs.push([name, value]);
        string lower = name.toLowerAscii();
        if lower == "content-length" {
            int|error cl = int:fromString(value.trim());
            if cl is int {
                contentLength = cl;
            }
        } else if lower == "transfer-encoding" && value.toLowerAscii().includes("chunked") {
            chunked = true;
        }
    }

    byte[] body = buf.slice(headerEnd + 4);
    if chunked {
        body = check readChunked(socket, body);
    } else if contentLength >= 0 {
        while body.length() < contentLength {
            readonly & byte[] chunk = check socket->readBytes();
            body.push(...chunk);
        }
        if body.length() > contentLength {
            body = body.slice(0, contentLength);
        }
    } else {
        // No framing headers: read until the peer closes (or the read times out).
        while true {
            readonly & byte[]|error chunk = socket->readBytes();
            if chunk is error {
                break;
            }
            body.push(...chunk);
        }
    }

    return [status, pairs, body];
}

// De-chunk a Transfer-Encoding: chunked body, reading more from the socket as needed.
isolated function readChunked(tcp:Client socket, byte[] initial) returns byte[]|error {
    byte[] crlf = [13, 10];
    byte[] buf = initial;
    byte[] out = [];
    int pos = 0;
    while true {
        int lineEnd = indexOfSub(buf, crlf, pos);
        while lineEnd < 0 {
            readonly & byte[] chunk = check socket->readBytes();
            buf.push(...chunk);
            lineEnd = indexOfSub(buf, crlf, pos);
        }
        string sizeLine = check string:fromBytes(buf.slice(pos, lineEnd));
        int? semi = sizeLine.indexOf(";");
        string hexPart = semi is int ? sizeLine.substring(0, semi) : sizeLine;
        int size = check parseHex(hexPart.trim());
        pos = lineEnd + 2;
        if size == 0 {
            break;
        }
        while buf.length() < pos + size + 2 {
            readonly & byte[] chunk = check socket->readBytes();
            buf.push(...chunk);
        }
        out.push(...buf.slice(pos, pos + size));
        pos = pos + size + 2;
    }
    return out;
}

// Build the outbound http:Response, relaying status, body and end-to-end headers exactly.
isolated function buildResponse([int, [string, string][], byte[]] raw) returns http:Response {
    int status = raw[0];
    [string, string][] pairs = raw[1];
    byte[] body = raw[2];

    http:Response response = new;
    response.statusCode = status;
    response.setBinaryPayload(body);

    string[] connectionListed = [];
    foreach [string, string] pair in pairs {
        if pair[0].toLowerAscii() == "connection" {
            connectionListed.push(...connectionTokens(pair[1]));
        }
    }

    map<boolean> seen = {};
    foreach [string, string] pair in pairs {
        string name = pair[0];
        string lower = name.toLowerAscii();
        if isHopByHop(name, connectionListed) {
            continue;
        }
        if lower == "content-length" || lower == "transfer-encoding" {
            continue;
        }
        if seen.hasKey(lower) {
            response.addHeader(name, pair[1]);
        } else {
            response.setHeader(name, pair[1]);
            seen[lower] = true;
        }
    }

    // setBinaryPayload defaulted Content-Type to octet-stream; drop it if the backend sent none.
    if !seen.hasKey("content-type") {
        response.removeHeader("content-type");
    }
    return response;
}

// Find the first index of `pattern` within `data` at or after `from`, or -1.
isolated function indexOfSub(byte[] data, byte[] pattern, int fromIndex) returns int {
    int n = data.length();
    int m = pattern.length();
    if m == 0 {
        return fromIndex;
    }
    int i = fromIndex < 0 ? 0 : fromIndex;
    while i + m <= n {
        int j = 0;
        while j < m && data[i + j] == pattern[j] {
            j += 1;
        }
        if j == m {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Split a string on CRLF boundaries.
isolated function splitLines(string text) returns string[] {
    string[] lines = [];
    string remaining = text;
    while true {
        int? idx = remaining.indexOf("\r\n");
        if idx is () {
            lines.push(remaining);
            break;
        }
        lines.push(remaining.substring(0, idx));
        remaining = remaining.substring(idx + 2);
    }
    return lines;
}

// Parse a hexadecimal string into an int.
isolated function parseHex(string hex) returns int|error {
    int[] cps = hex.toCodePointInts();
    if cps.length() == 0 {
        return error("empty hex length");
    }
    int result = 0;
    foreach int cp in cps {
        int digit;
        if cp >= 48 && cp <= 57 {
            digit = cp - 48;
        } else if cp >= 97 && cp <= 102 {
            digit = cp - 87;
        } else if cp >= 65 && cp <= 70 {
            digit = cp - 55;
        } else {
            return error("invalid hex digit");
        }
        result = result * 16 + digit;
    }
    return result;
}
