import ballerina/http;
import ballerina/tcp;

// Fixed listener port for the router.
const int ROUTER_PORT = 62772;

// Backend origins keyed by messageType.
const string ORDERS_HOST = "127.0.0.1";
const int ORDERS_PORT = 62773;
const string INVOICES_HOST = "127.0.0.1";
const int INVOICES_PORT = 62774;

const string CRLF = "\r\n";

// Hop-by-hop headers (RFC 7230 6.1) plus Host, Content-Length and the HTTP/2
// upgrade markers must never be relayed end-to-end. Kept lowercase for
// case-insensitive comparison.
final readonly & string[] HOP_BY_HOP = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "http2-settings",
    "host",
    "content-length"
];

isolated function isHopByHop(string name) returns boolean {
    return HOP_BY_HOP.indexOf(name.toLowerAscii()) != ();
}

// Extracts the lowercased header-name tokens listed in one or more `Connection`
// header values. Any header named here is hop-by-hop for this hop and must be
// stripped (RFC 7230 6.1).
isolated function connectionTokens(string[] connectionValues) returns string[] {
    string[] tokens = [];
    foreach string value in connectionValues {
        foreach string part in re `,`.split(value) {
            string token = part.trim().toLowerAscii();
            if token != "" {
                tokens.push(token);
            }
        }
    }
    return tokens;
}

service on new http:Listener(ROUTER_PORT) {

    isolated resource function get health() returns http:Ok {
        return http:OK;
    }

    isolated resource function post messages(http:Request req) returns http:Response|http:BadRequest {
        // Read the raw body once; it is used for validation and forwarded verbatim.
        byte[]|error rawBody = req.getBinaryPayload();
        if rawBody is error {
            return <http:BadRequest>{body: {"error": "invalid request body"}};
        }

        // Validate against the input schema without contacting any backend.
        string? messageType = extractMessageType(rawBody);
        if messageType is () {
            return <http:BadRequest>{body: {"error": "request does not satisfy schema"}};
        }

        string host = messageType == "order" ? ORDERS_HOST : INVOICES_HOST;
        int port = messageType == "order" ? ORDERS_PORT : INVOICES_PORT;

        http:Response|error resp = rawForward(host, port, req, rawBody);
        if resp is error {
            http:Response bad = new;
            bad.statusCode = 502;
            bad.setPayload({"error": "backend unavailable"});
            return bad;
        }
        return resp;
    }
}

// Returns the messageType if the raw body is a JSON object with a "messageType"
// string field equal to "order" or "invoice"; otherwise returns ().
isolated function extractMessageType(byte[] rawBody) returns string? {
    string|error text = string:fromBytes(rawBody);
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
    if messageType == "order" || messageType == "invoice" {
        return messageType;
    }
    return ();
}

// Forwards the inbound request to the backend over a raw TCP socket writing
// HTTP/1.1 by hand. This is deliberate: Ballerina's HTTP client always emits a
// `Connection` (keep-alive/close) header and cannot be told to omit it, so a
// hand-written request is the only way to guarantee no hop-by-hop headers reach
// the backend. Method, path, query, raw body and end-to-end headers are
// preserved; Host and Content-Length are set from the connection, not forwarded.
isolated function rawForward(string host, int port, http:Request req, byte[] body) returns http:Response|error {
    string requestLine = req.method + " " + req.rawPath + " HTTP/1.1" + CRLF;
    string headerBlock = "Host: " + host + ":" + port.toString() + CRLF;
    headerBlock += "Content-Length: " + body.length().toString() + CRLF;

    // Headers named in the inbound `Connection` header are hop-by-hop too.
    string[] connHop = [];
    string[]|error connValues = req.getHeaders("connection");
    if connValues is string[] {
        connHop = connectionTokens(connValues);
    }

    foreach string name in req.getHeaderNames() {
        if isHopByHop(name) || connHop.indexOf(name.toLowerAscii()) != () {
            continue;
        }
        string[]|error values = req.getHeaders(name);
        if values is string[] {
            foreach string v in values {
                headerBlock += name + ": " + v + CRLF;
            }
        }
    }
    headerBlock += CRLF;

    byte[] requestBytes = [...(requestLine + headerBlock).toBytes(), ...body];

    tcp:Client socket = check new (host, port, timeout = 60);
    error? writeErr = socket->writeBytes(requestBytes);
    if writeErr is error {
        error? ignore = socket->close();
        return writeErr;
    }

    byte[] buf = [];
    boolean parsedHead = false;
    int bodyStart = -1;
    int statusCode = 0;
    [string, string][] headerPairs = [];
    boolean chunked = false;
    int contentLength = -1;

    while true {
        if !parsedHead {
            int headerEnd = findHeaderEnd(buf);
            if headerEnd >= 0 {
                parsedHead = true;
                bodyStart = headerEnd + 4;
                byte[] headRegion = buf.slice(0, headerEnd);
                string headText = check string:fromBytes(headRegion);
                [statusCode, headerPairs, chunked, contentLength] = parseHead(headText);
            }
        }
        if parsedHead {
            if chunked {
                [byte[], boolean] [_, done] = dechunk(buf.slice(bodyStart, buf.length()));
                if done {
                    break;
                }
            } else if contentLength >= 0 {
                if buf.length() >= bodyStart + contentLength {
                    break;
                }
            }
            // Otherwise (no length, not chunked): read until the peer closes.
        }
        (readonly & byte[])|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            break; // peer closed the connection or timed out
        }
        buf.push(...chunk);
    }
    error? ignore = socket->close();

    if !parsedHead {
        return error("malformed backend response");
    }

    byte[] rawResponseBody = buf.slice(bodyStart, buf.length());
    byte[] responseBody;
    if chunked {
        [byte[], boolean] [decoded, _] = dechunk(rawResponseBody);
        responseBody = decoded;
    } else if contentLength >= 0 {
        int end = contentLength < rawResponseBody.length() ? contentLength : rawResponseBody.length();
        responseBody = rawResponseBody.slice(0, end);
    } else {
        responseBody = rawResponseBody;
    }

    http:Response resp = new;
    resp.statusCode = statusCode;
    resp.setBinaryPayload(responseBody);
    // Headers named in the backend's `Connection` header are hop-by-hop too.
    string[] respConnHop = [];
    foreach [string, string] [name, value] in headerPairs {
        if name.toLowerAscii() == "connection" {
            respConnHop.push(...connectionTokens([value]));
        }
    }

    // Relay end-to-end response headers exactly (content-type overrides the
    // default set by setBinaryPayload); framing headers are recomputed.
    foreach [string, string] [name, value] in headerPairs {
        if isHopByHop(name) || respConnHop.indexOf(name.toLowerAscii()) != () {
            continue;
        }
        error? setErr = trap resp.addHeader(name, value);
        if setErr is error {
            // ignore headers the runtime refuses to set
        }
    }
    return resp;
}

// Finds the index of the CRLFCRLF that terminates the response header block,
// or -1 if not yet present.
isolated function findHeaderEnd(byte[] buf) returns int {
    int n = buf.length();
    int i = 0;
    while i + 3 < n {
        if buf[i] == 13 && buf[i + 1] == 10 && buf[i + 2] == 13 && buf[i + 3] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Parses the status line and headers. Returns the status code, the header
// name/value pairs, whether the body is chunked, and the content length (-1 if
// absent).
isolated function parseHead(string headText) returns [int, [string, string][], boolean, int] {
    string[] lines = re `\r\n`.split(headText);
    int statusCode = 0;
    if lines.length() > 0 {
        string statusLine = lines[0];
        int? sp = statusLine.indexOf(" ");
        if sp is int {
            string rest = statusLine.substring(sp + 1).trim();
            int? sp2 = rest.indexOf(" ");
            string codeStr = sp2 is int ? rest.substring(0, sp2) : rest;
            int|error code = int:fromString(codeStr.trim());
            if code is int {
                statusCode = code;
            }
        }
    }

    [string, string][] pairs = [];
    boolean chunked = false;
    int contentLength = -1;
    int idx = 1;
    while idx < lines.length() {
        string line = lines[idx];
        idx += 1;
        if line.trim() == "" {
            continue;
        }
        int? colon = line.indexOf(":");
        if colon is () {
            continue;
        }
        string name = line.substring(0, colon).trim();
        string value = line.substring(colon + 1).trim();
        pairs.push([name, value]);
        string lname = name.toLowerAscii();
        if lname == "content-length" {
            int|error cl = int:fromString(value);
            if cl is int {
                contentLength = cl;
            }
        } else if lname == "transfer-encoding" && value.toLowerAscii().includes("chunked") {
            chunked = true;
        }
    }
    return [statusCode, pairs, chunked, contentLength];
}

// Decodes a (possibly partial) chunked body. Returns the decoded bytes and
// whether the terminating zero-length chunk was reached.
isolated function dechunk(byte[] data) returns [byte[], boolean] {
    byte[] out = [];
    int n = data.length();
    int i = 0;
    while true {
        int lineEnd = indexOfCRLF(data, i);
        if lineEnd < 0 {
            return [out, false];
        }
        byte[] sizeBytes = data.slice(i, lineEnd);
        string|error sizeLine = string:fromBytes(sizeBytes);
        if sizeLine is error {
            return [out, false];
        }
        int size = parseHexPrefix(sizeLine);
        int dataStart = lineEnd + 2;
        if size == 0 {
            return [out, true];
        }
        if dataStart + size + 2 > n {
            return [out, false];
        }
        out.push(...data.slice(dataStart, dataStart + size));
        i = dataStart + size + 2;
    }
}

// Finds the index of the next CRLF at or after `from`, or -1.
isolated function indexOfCRLF(byte[] data, int startIndex) returns int {
    int n = data.length();
    int i = startIndex;
    while i + 1 < n {
        if data[i] == 13 && data[i + 1] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Parses a leading hex number (ignoring any ";" chunk extensions).
isolated function parseHexPrefix(string s) returns int {
    string t = s.trim();
    int? semi = t.indexOf(";");
    if semi is int {
        t = t.substring(0, semi);
    }
    t = t.trim().toLowerAscii();
    int val = 0;
    foreach int cp in t.toCodePointInts() {
        int digit;
        if cp >= 48 && cp <= 57 {
            digit = cp - 48;
        } else if cp >= 97 && cp <= 102 {
            digit = cp - 87;
        } else {
            break;
        }
        val = val * 16 + digit;
    }
    return val;
}
