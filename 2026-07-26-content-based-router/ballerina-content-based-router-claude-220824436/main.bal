import ballerina/http;
import ballerina/tcp;

// Backend origins. The incoming path and query are appended to these.
const string ORDERS_HOST = "127.0.0.1";
const int ORDERS_PORT = 56880;
const string INVOICES_HOST = "127.0.0.1";
const int INVOICES_PORT = 56881;

service / on new http:Listener(56879) {

    // Readiness probe.
    resource function get health() returns http:Ok {
        return {body: "OK"};
    }

    // Content-based router.
    resource function post messages(http:Request req) returns http:Response {
        byte[]|http:ClientError body = req.getBinaryPayload();
        if body is http:ClientError {
            return badRequest();
        }

        [string, int]? target = selectBackend(body);
        if target is () {
            return badRequest();
        }
        [string, int] [host, port] = target;

        http:Response|error relayed = forward(host, port, req, body);
        if relayed is error {
            http:Response err = new;
            err.statusCode = http:STATUS_BAD_GATEWAY;
            return err;
        }
        return relayed;
    }
}

// Validates the raw body against the input schema and returns the matching
// backend [host, port], or `()` when the request is invalid.
isolated function selectBackend(byte[] rawBody) returns [string, int]? {
    string|error text = string:fromBytes(rawBody);
    if text is error {
        return ();
    }

    json|error parsed = text.fromJsonString();
    if parsed !is map<json> {
        // Not valid JSON, or not a JSON object as the schema requires.
        return ();
    }

    json messageType = parsed["messageType"];
    if messageType !is string {
        // Missing or non-string "messageType".
        return ();
    }

    if messageType == "order" {
        return [ORDERS_HOST, ORDERS_PORT];
    }
    if messageType == "invoice" {
        return [INVOICES_HOST, INVOICES_PORT];
    }
    // Not in the allowed enum.
    return ();
}

// Forwards the request to the backend over a raw HTTP/1.1 connection so that
// no Connection or other hop-by-hop header is emitted to the backend, then
// relays the backend response with hop-by-hop headers stripped.
isolated function forward(string host, int port, http:Request req, byte[] body) returns http:Response|error {
    string requestTarget = req.rawPath;
    string method = req.method;

    string[] headerLines = buildForwardHeaders(req);

    string head = method + " " + requestTarget + " HTTP/1.1\r\n";
    head += "Host: " + host + ":" + port.toString() + "\r\n";
    foreach string line in headerLines {
        head += line + "\r\n";
    }
    head += "Content-Length: " + body.length().toString() + "\r\n\r\n";

    byte[] requestBytes = [];
    appendBytes(requestBytes, head.toBytes());
    appendBytes(requestBytes, body);

    tcp:Client socket = check new (host, port, timeout = 60);
    tcp:Error? writeResult = socket->writeBytes(requestBytes);
    if writeResult is tcp:Error {
        error? closeErr = socket->close();
        return writeResult;
    }

    http:Response|error response = readResponse(socket);
    error? closeErr = socket->close();
    return response;
}

// Builds the request header lines to forward: every end-to-end inbound header,
// excluding Host, Content-Length and any hop-by-hop header (the standard set
// plus those named in the inbound Connection header).
isolated function buildForwardHeaders(http:Request req) returns string[] {
    map<boolean> hop = standardHopByHop();
    string[]|http:HeaderNotFoundError connValues = req.getHeaders("connection");
    if connValues is string[] {
        foreach string value in connValues {
            foreach string token in re `,`.split(value) {
                hop[token.trim().toLowerAscii()] = true;
            }
        }
    }

    string[] lines = [];
    foreach string name in req.getHeaderNames() {
        string lower = name.toLowerAscii();
        if lower == "host" || lower == "content-length" || hop.hasKey(lower) {
            continue;
        }
        string[]|http:HeaderNotFoundError values = req.getHeaders(name);
        if values is string[] {
            foreach string value in values {
                lines.push(name + ": " + value);
            }
        }
    }
    return lines;
}

// Reads and parses a full HTTP/1.1 response from the socket and turns it into
// an http:Response with hop-by-hop headers stripped.
isolated function readResponse(tcp:Client socket) returns http:Response|error {
    byte[] buffer = [];
    int headerEnd = -1;
    while headerEnd < 0 {
        byte[]|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            return error("connection closed before response headers were complete");
        }
        appendBytes(buffer, chunk);
        headerEnd = indexOfDoubleCRLF(buffer);
    }

    string headerText = check string:fromBytes(buffer.slice(0, headerEnd));
    string[] lines = re `\r\n`.split(headerText);
    if lines.length() == 0 {
        return error("empty response");
    }

    // Status line: "HTTP/1.1 <code> <reason>".
    string[] statusParts = re ` `.split(lines[0]);
    if statusParts.length() < 2 {
        return error("malformed status line");
    }
    int statusCode = check int:fromString(statusParts[1]);

    // Header lines.
    [string, string][] headers = [];
    foreach int i in 1 ..< lines.length() {
        string line = lines[i];
        int? colon = line.indexOf(":");
        if colon is () {
            continue;
        }
        string name = line.substring(0, colon).trim();
        string value = line.substring(colon + 1).trim();
        headers.push([name, value]);
    }

    // Determine hop-by-hop set (standard + Connection-listed) and framing.
    map<boolean> hop = standardHopByHop();
    string contentType = "application/octet-stream";
    int contentLength = -1;
    boolean chunked = false;
    foreach [string, string] [name, value] in headers {
        string lower = name.toLowerAscii();
        if lower == "connection" {
            foreach string token in re `,`.split(value) {
                hop[token.trim().toLowerAscii()] = true;
            }
        } else if lower == "content-type" {
            contentType = value;
        } else if lower == "content-length" {
            contentLength = check int:fromString(value.trim());
        } else if lower == "transfer-encoding" && value.toLowerAscii().includes("chunked") {
            chunked = true;
        }
    }

    // Body bytes already read past the header terminator.
    byte[] initial = buffer.slice(headerEnd + 4);
    byte[] responseBody;
    if chunked {
        responseBody = check readChunkedBody(socket, initial);
    } else if contentLength >= 0 {
        responseBody = check readFixedBody(socket, initial, contentLength);
    } else {
        responseBody = check readUntilClose(socket, initial);
    }

    http:Response out = new;
    out.statusCode = statusCode;
    out.setBinaryPayload(responseBody, contentType);
    foreach [string, string] [name, value] in headers {
        string lower = name.toLowerAscii();
        // Content-Length is recomputed from the payload; Content-Type is set
        // via setBinaryPayload; hop-by-hop headers are dropped.
        if lower == "content-length" || lower == "content-type" || hop.hasKey(lower) {
            continue;
        }
        out.addHeader(name, value);
    }
    return out;
}

isolated function readFixedBody(tcp:Client socket, byte[] initial, int length) returns byte[]|error {
    byte[] work = initial;
    while work.length() < length {
        byte[]|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            return error("connection closed before body was complete");
        }
        appendBytes(work, chunk);
    }
    return work.slice(0, length);
}

isolated function readUntilClose(tcp:Client socket, byte[] initial) returns byte[]|error {
    byte[] work = initial;
    while true {
        byte[]|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            break;
        }
        appendBytes(work, chunk);
    }
    return work;
}

isolated function readChunkedBody(tcp:Client socket, byte[] initial) returns byte[]|error {
    byte[] work = initial;
    int pos = 0;
    byte[] out = [];
    while true {
        int lineEnd = indexOfCRLF(work, pos);
        while lineEnd < 0 {
            check readMore(socket, work);
            lineEnd = indexOfCRLF(work, pos);
        }
        string sizeLine = check string:fromBytes(work.slice(pos, lineEnd));
        int size = check parseHexSize(sizeLine);
        pos = lineEnd + 2;
        if size == 0 {
            break;
        }
        while work.length() < pos + size + 2 {
            check readMore(socket, work);
        }
        appendBytes(out, work.slice(pos, pos + size));
        pos = pos + size + 2; // skip the chunk data and its trailing CRLF
    }
    return out;
}

isolated function readMore(tcp:Client socket, byte[] work) returns error? {
    byte[]|tcp:Error chunk = socket->readBytes();
    if chunk is tcp:Error {
        return error("connection closed before chunked body was complete");
    }
    appendBytes(work, chunk);
    return;
}

// Appends src onto dst in place.
isolated function appendBytes(byte[] dst, byte[] src) {
    foreach byte b in src {
        dst.push(b);
    }
}

isolated function indexOfDoubleCRLF(byte[] buf) returns int {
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

isolated function indexOfCRLF(byte[] buf, int fromIndex) returns int {
    int n = buf.length();
    int i = fromIndex;
    while i + 1 < n {
        if buf[i] == 13 && buf[i + 1] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

isolated function parseHexSize(string line) returns int|error {
    string hex = line;
    int? semi = hex.indexOf(";");
    if semi is int {
        hex = hex.substring(0, semi);
    }
    hex = hex.trim().toLowerAscii();
    if hex.length() == 0 {
        return error("empty chunk size");
    }
    int value = 0;
    foreach int i in 0 ..< hex.length() {
        string ch = hex.substring(i, i + 1);
        int? digit = "0123456789abcdef".indexOf(ch);
        if digit is () {
            return error("invalid chunk size");
        }
        value = value * 16 + digit;
    }
    return value;
}

isolated function standardHopByHop() returns map<boolean> {
    return {
        "connection": true,
        "keep-alive": true,
        "proxy-authenticate": true,
        "proxy-authorization": true,
        "te": true,
        "trailer": true,
        "transfer-encoding": true,
        "upgrade": true
    };
}

isolated function badRequest() returns http:Response {
    http:Response resp = new;
    resp.statusCode = http:STATUS_BAD_REQUEST;
    return resp;
}
