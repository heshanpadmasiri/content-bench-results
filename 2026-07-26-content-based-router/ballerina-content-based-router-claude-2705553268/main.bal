import ballerina/http;
import ballerina/tcp;

// Fixed listener port for the content-based router service.
const int ROUTER_PORT = 58642;

// Backend origins keyed by messageType.
const string BACKEND_HOST = "127.0.0.1";
const int ORDERS_PORT = 58643;
const int INVOICES_PORT = 58644;

listener http:Listener routerListener = new (ROUTER_PORT);

service / on routerListener {

    // Readiness probe.
    resource function get health() returns http:Ok {
        return {body: {status: "ok"}};
    }

    // Content-based router entry point.
    resource function post messages(http:Request req) returns http:Response {
        // Read the raw body once so it can be validated and forwarded verbatim.
        byte[]|error rawBodyResult = req.getBinaryPayload();
        byte[] rawBody = rawBodyResult is byte[] ? rawBodyResult : [];

        // Validate: must be well-formed JSON satisfying the input schema.
        string|error text = string:fromBytes(rawBody);
        if text is error {
            return badRequest();
        }
        json|error parsed = text.fromJsonString();
        if parsed !is map<json> {
            return badRequest();
        }
        json messageType = parsed["messageType"];
        if messageType !is string {
            return badRequest();
        }

        int backendPort;
        if messageType == "order" {
            backendPort = ORDERS_PORT;
        } else if messageType == "invoice" {
            backendPort = INVOICES_PORT;
        } else {
            return badRequest();
        }

        // Collect end-to-end request headers, dropping hop-by-hop, Host and
        // Content-Length. The proxy sets its own Host/Content-Length and emits
        // no Connection header at all.
        // Header names listed in the inbound Connection header are hop-by-hop
        // for this hop (RFC 7230) and must not be forwarded.
        string[] connTokens = [];
        string[]|error connValues = req.getHeaders("Connection");
        if connValues is string[] {
            connTokens = connectionTokens(connValues);
        }

        [string, string][] outHeaders = [];
        foreach string name in req.getHeaderNames() {
            string lower = name.toLowerAscii();
            if isHopByHop(lower) || lower == "host" || lower == "content-length"
                    || connTokens.indexOf(lower) is int {
                continue;
            }
            string[]|error values = req.getHeaders(name);
            if values is string[] {
                foreach string value in values {
                    outHeaders.push([name, value]);
                }
            }
        }

        // Forward over a raw socket so exact wire headers are controlled.
        http:Response|error relayed = forward(BACKEND_HOST, backendPort, req.rawPath, outHeaders, rawBody);
        if relayed is error {
            http:Response err = new;
            err.statusCode = http:STATUS_BAD_GATEWAY;
            return err;
        }
        return relayed;
    }
}

// Forwards the request to host:port over a raw TCP connection and returns the
// backend response, relaying status, body and end-to-end headers exactly.
function forward(string host, int port, string rawPath, [string, string][] outHeaders, byte[] body)
        returns http:Response|error {
    // Assemble the request line, headers and body on the wire.
    string reqText = "POST " + rawPath + " HTTP/1.1\r\n";
    reqText += "Host: " + host + ":" + port.toString() + "\r\n";
    foreach var [name, value] in outHeaders {
        reqText += name + ": " + value + "\r\n";
    }
    reqText += "Content-Length: " + body.length().toString() + "\r\n";
    reqText += "\r\n";
    byte[] reqBytes = reqText.toBytes();
    reqBytes.push(...body);

    tcp:Client socket = check new (host, port, timeout = 30d);
    error? writeErr = socket->writeBytes(reqBytes);
    if writeErr is error {
        closeQuietly(socket);
        return writeErr;
    }

    // Read until the end of the response header block.
    byte[] buf = [];
    int headerEnd = -1;
    while headerEnd < 0 {
        byte[]|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            break;
        }
        buf.push(...chunk);
        headerEnd = findDoubleCRLF(buf);
    }
    if headerEnd < 0 {
        closeQuietly(socket);
        return error("incomplete response headers");
    }

    string headerStr = check string:fromBytes(buf.slice(0, headerEnd));
    string[] lines = splitCRLF(headerStr);
    int statusCode = check parseStatusCode(lines[0]);

    [string, string][] respHeaders = [];
    int idx = 1;
    while idx < lines.length() {
        string line = lines[idx];
        int? colon = line.indexOf(":");
        if colon is int && colon > 0 {
            respHeaders.push([line.substring(0, colon).trim(), line.substring(colon + 1).trim()]);
        }
        idx += 1;
    }

    // Bytes already read past the header block start the body.
    byte[] rest = buf.slice(headerEnd + 4);

    boolean chunked = false;
    int? contentLen = ();
    foreach var [n, v] in respHeaders {
        string ln = n.toLowerAscii();
        if ln == "transfer-encoding" && v.toLowerAscii().includes("chunked") {
            chunked = true;
        } else if ln == "content-length" {
            contentLen = check int:fromString(v.trim());
        }
    }

    byte[] bodyBytes;
    if chunked {
        bodyBytes = check readChunked(socket, rest);
    } else if contentLen is int {
        while rest.length() < contentLen {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                break;
            }
            rest.push(...chunk);
        }
        bodyBytes = rest.length() > contentLen ? rest.slice(0, contentLen) : rest;
    } else {
        // No framing headers: read until the peer closes the connection.
        while true {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                break;
            }
            rest.push(...chunk);
        }
        bodyBytes = rest;
    }
    closeQuietly(socket);

    // Header names listed in the backend's Connection header are hop-by-hop and
    // must not be relayed to the client.
    string[] respConnTokens = [];
    foreach var [n, v] in respHeaders {
        if n.toLowerAscii() == "connection" {
            respConnTokens.push(...connectionTokens([v]));
        }
    }

    // Build the relayed response, dropping hop-by-hop and framing headers.
    http:Response resp = new;
    resp.statusCode = statusCode;
    resp.setBinaryPayload(bodyBytes);
    string[] written = [];
    foreach var [n, v] in respHeaders {
        string ln = n.toLowerAscii();
        if isHopByHop(ln) || ln == "content-length" || respConnTokens.indexOf(ln) is int {
            continue;
        }
        if written.indexOf(ln) is int {
            resp.addHeader(n, v);
        } else {
            resp.setHeader(n, v);
            written.push(ln);
        }
    }
    return resp;
}

// Decodes a chunked-transfer-encoded body, reading more bytes as needed.
function readChunked(tcp:Client socket, byte[] initial) returns byte[]|error {
    byte[] buf = initial;
    byte[] out = [];
    int pos = 0;
    while true {
        int lineEnd = findCRLF(buf, pos);
        while lineEnd < 0 {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                return error("truncated chunk size");
            }
            buf.push(...chunk);
            lineEnd = findCRLF(buf, pos);
        }
        string sizeLine = check string:fromBytes(buf.slice(pos, lineEnd));
        int? semi = sizeLine.indexOf(";");
        string hex = semi is int ? sizeLine.substring(0, semi) : sizeLine;
        int size = check parseHex(hex.trim());
        pos = lineEnd + 2;
        if size == 0 {
            break;
        }
        while buf.length() < pos + size + 2 {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                return error("truncated chunk body");
            }
            buf.push(...chunk);
        }
        out.push(...buf.slice(pos, pos + size));
        pos = pos + size + 2;
    }
    return out;
}

// Parses the numeric status code from an HTTP status line.
function parseStatusCode(string statusLine) returns int|error {
    int? sp1 = statusLine.indexOf(" ");
    if sp1 !is int {
        return error("malformed status line");
    }
    string afterVersion = statusLine.substring(sp1 + 1);
    int? sp2 = afterVersion.indexOf(" ");
    string codeStr = sp2 is int ? afterVersion.substring(0, sp2) : afterVersion;
    return int:fromString(codeStr.trim());
}

// Parses a lowercase/uppercase hex string into an int.
function parseHex(string hex) returns int|error {
    string digits = "0123456789abcdef";
    int result = 0;
    foreach string:Char ch in hex {
        int? d = digits.indexOf(ch.toLowerAscii());
        if d !is int {
            return error("invalid hex digit");
        }
        result = result * 16 + d;
    }
    return result;
}

// Returns the index of the first CRLFCRLF in buf, or -1.
function findDoubleCRLF(byte[] buf) returns int {
    int i = 0;
    while i + 4 <= buf.length() {
        if buf[i] == 13 && buf[i + 1] == 10 && buf[i + 2] == 13 && buf[i + 3] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Returns the index of the first CRLF in buf at or after `fromIdx`, or -1.
function findCRLF(byte[] buf, int fromIdx) returns int {
    int i = fromIdx;
    while i + 2 <= buf.length() {
        if buf[i] == 13 && buf[i + 1] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Splits a string on CRLF boundaries.
function splitCRLF(string s) returns string[] {
    string[] result = [];
    int len = s.length();
    int segStart = 0;
    int i = 0;
    while i + 1 < len {
        if s[i] == "\r" && s[i + 1] == "\n" {
            result.push(s.substring(segStart, i));
            i += 2;
            segStart = i;
        } else {
            i += 1;
        }
    }
    if segStart < len {
        result.push(s.substring(segStart, len));
    }
    return result;
}

// Parses comma-separated Connection header values into lowercase tokens.
function connectionTokens(string[] headerValues) returns string[] {
    string[] tokens = [];
    foreach string v in headerValues {
        int len = v.length();
        int segStart = 0;
        int i = 0;
        while i <= len {
            if i == len || v[i] == "," {
                if i > segStart {
                    string tok = v.substring(segStart, i).trim().toLowerAscii();
                    if tok.length() > 0 {
                        tokens.push(tok);
                    }
                }
                segStart = i + 1;
            }
            i += 1;
        }
    }
    return tokens;
}

// Closes the socket, ignoring any error.
function closeQuietly(tcp:Client socket) {
    error? closeErr = socket->close();
    if closeErr is error {
        // Best-effort close; nothing to recover.
    }
}

// Returns a 400 response produced without contacting any backend.
function badRequest() returns http:Response {
    http:Response resp = new;
    resp.statusCode = http:STATUS_BAD_REQUEST;
    return resp;
}

// Hop-by-hop headers that must not cross the proxy boundary.
function isHopByHop(string lower) returns boolean {
    return lower == "connection"
        || lower == "keep-alive"
        || lower == "proxy-authenticate"
        || lower == "proxy-authorization"
        || lower == "te"
        || lower == "trailer"
        || lower == "trailers"
        || lower == "transfer-encoding"
        || lower == "upgrade";
}
