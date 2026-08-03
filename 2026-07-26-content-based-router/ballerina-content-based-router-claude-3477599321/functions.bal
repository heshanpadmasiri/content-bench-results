import ballerina/http;
import ballerina/tcp;

// Request headers that must never be forwarded to the backend. Hop-by-hop
// headers plus Host and Content-Length (both are recomputed for the backend
// connection). Content-Type is intentionally NOT here: it is forwarded verbatim.
final readonly & string[] REQUEST_STRIP = [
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

// Response headers that must never be relayed to the caller (hop-by-hop).
// Content-Length is recomputed by the listener from the relayed body.
final readonly & string[] RESPONSE_STRIP = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "content-length"
];

// Validates the raw request body against the input schema and, if valid,
// returns the routing target `messageType` ("order" or "invoice").
// Returns () when the body is not valid JSON or does not satisfy the schema.
isolated function routeFor(byte[] body) returns string? {
    string|error text = string:fromBytes(body);
    if text is error {
        return ();
    }
    json|error parsed = text.fromJsonString();
    if parsed !is map<json> {
        return ();
    }
    json messageType = parsed["messageType"];
    if messageType is string && (messageType == "order" || messageType == "invoice") {
        return messageType;
    }
    return ();
}

// Collects the header names listed in the request's `Connection` header; these
// are connection-specific (hop-by-hop) and must not be forwarded.
isolated function connectionTokens(http:Request req) returns string[] {
    string[] tokens = [];
    string[]|error connection = req.getHeaders("connection");
    if connection is string[] {
        foreach string value in connection {
            foreach string token in re `,`.split(value) {
                tokens.push(token.trim().toLowerAscii());
            }
        }
    }
    return tokens;
}

// Serializes the outbound HTTP/1.1 request wire bytes. Preserves the method,
// path, query, raw body and end-to-end headers exactly (byte-for-byte), while
// dropping hop-by-hop headers, the incoming Host and Content-Length. A fresh
// Host (the backend authority) and a recomputed Content-Length are added; no
// Connection header is emitted so none reaches the backend.
isolated function buildRawRequest(http:Request req, string host, int port, byte[] body) returns byte[] {
    string[] lines = [];
    lines.push(string `POST ${req.rawPath} HTTP/1.1`);
    lines.push(string `Host: ${host}:${port}`);

    string[] connTokens = connectionTokens(req);
    foreach string name in req.getHeaderNames() {
        string lname = name.toLowerAscii();
        if REQUEST_STRIP.indexOf(lname) != () || connTokens.indexOf(lname) != () {
            continue;
        }
        string[]|error values = req.getHeaders(name);
        if values is string[] {
            foreach string value in values {
                lines.push(string `${name}: ${value}`);
            }
        }
    }
    lines.push(string `Content-Length: ${body.length()}`);

    string headerBlock = string:'join("\r\n", ...lines) + "\r\n\r\n";
    byte[] out = headerBlock.toBytes();
    out.push(...body);
    return out;
}

// Forwards the request to the backend over a raw TCP connection and relays the
// backend response. Raw sockets are used so the exact wire headers are under
// this application's control (the HTTP client transport would otherwise inject
// hop-by-hop headers such as `Connection` and reformat `Content-Type`).
isolated function forward(http:Request req, string host, int port, byte[] body) returns http:Response|error {
    byte[] requestBytes = buildRawRequest(req, host, port, body);

    tcp:Client socket = check new (host, port);
    do {
        check socket->writeBytes(requestBytes);

        byte[] buffer = [];
        int headerEnd = -1;
        int contentLength = -1;
        boolean chunked = false;
        boolean complete = false;

        while !complete {
            readonly & byte[]|error chunk = socket->readBytes();
            if chunk is error {
                // Peer closed the connection: whatever has been read is final.
                break;
            }
            buffer.push(...chunk);

            if headerEnd < 0 {
                headerEnd = indexOfHeaderEnd(buffer);
                if headerEnd >= 0 {
                    [contentLength, chunked] = transferInfo(buffer, headerEnd);
                }
            }
            if headerEnd >= 0 {
                int bodyStart = headerEnd + 4;
                if chunked {
                    complete = indexOfSub(buffer, [48, 13, 10, 13, 10], bodyStart) >= 0;
                } else if contentLength >= 0 {
                    complete = buffer.length() >= bodyStart + contentLength;
                }
                // Otherwise: no length delimiter, read until the peer closes.
            }
        }
        check socket->close();
        return buildResponse(buffer, headerEnd, chunked, contentLength);
    } on fail error e {
        error? closeError = socket->close();
        if closeError is error {
            // Best-effort close; the original failure is what matters.
        }
        return e;
    }
}

// Locates the CRLFCRLF separating headers from the body. Returns -1 if absent.
isolated function indexOfHeaderEnd(byte[] buffer) returns int {
    int i = 0;
    while i + 3 < buffer.length() {
        if buffer[i] == 13 && buffer[i + 1] == 10 && buffer[i + 2] == 13 && buffer[i + 3] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Finds the next CRLF starting at `offset`. Returns -1 if absent.
isolated function indexOfCrlf(byte[] buffer, int offset) returns int {
    int i = offset;
    while i + 1 < buffer.length() {
        if buffer[i] == 13 && buffer[i + 1] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Finds `sub` within `buffer` starting at `offset`. Returns -1 if absent.
isolated function indexOfSub(byte[] buffer, byte[] sub, int offset) returns int {
    int n = buffer.length();
    int m = sub.length();
    int i = offset < 0 ? 0 : offset;
    while i + m <= n {
        int j = 0;
        while j < m && buffer[i + j] == sub[j] {
            j += 1;
        }
        if j == m {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Reads Content-Length and chunked-ness from the response header block.
isolated function transferInfo(byte[] buffer, int headerEnd) returns [int, boolean] {
    string|error headerText = string:fromBytes(buffer.slice(0, headerEnd));
    if headerText is error {
        return [-1, false];
    }
    int contentLength = -1;
    boolean chunked = false;
    foreach string line in re `\r?\n`.split(headerText) {
        int? colon = line.indexOf(":");
        if colon is () {
            continue;
        }
        string name = line.substring(0, colon).trim().toLowerAscii();
        string value = line.substring(colon + 1).trim();
        if name == "content-length" {
            int|error parsed = int:fromString(value);
            if parsed is int {
                contentLength = parsed;
            }
        } else if name == "transfer-encoding" && value.toLowerAscii().includes("chunked") {
            chunked = true;
        }
    }
    return [contentLength, chunked];
}

// Parses a hex string (a chunk size) into an int.
isolated function parseHex(string hex) returns int|error {
    if hex.length() == 0 {
        return error("empty hex");
    }
    int result = 0;
    foreach int cp in hex.toLowerAscii().toCodePointInts() {
        int digit;
        if cp >= 48 && cp <= 57 {
            digit = cp - 48;
        } else if cp >= 97 && cp <= 102 {
            digit = cp - 87;
        } else {
            return error("invalid hex digit");
        }
        result = result * 16 + digit;
    }
    return result;
}

// Decodes a chunked-transfer body into its raw bytes.
isolated function decodeChunked(byte[] buffer, int bodyStart) returns byte[] {
    byte[] out = [];
    int pos = bodyStart;
    int n = buffer.length();
    while pos < n {
        int lineEnd = indexOfCrlf(buffer, pos);
        if lineEnd < 0 {
            break;
        }
        string|error sizeLine = string:fromBytes(buffer.slice(pos, lineEnd));
        if sizeLine is error {
            break;
        }
        string sizeHex = sizeLine.trim();
        int? semicolon = sizeHex.indexOf(";");
        if semicolon is int {
            sizeHex = sizeHex.substring(0, semicolon);
        }
        int|error size = parseHex(sizeHex.trim());
        if size is error || size == 0 {
            break;
        }
        int dataStart = lineEnd + 2;
        int dataEnd = dataStart + size;
        if dataEnd > n {
            dataEnd = n;
        }
        out.push(...buffer.slice(dataStart, dataEnd));
        pos = dataEnd + 2;
    }
    return out;
}

// Builds the caller-facing response from the raw backend response bytes,
// relaying the status, body and end-to-end headers while stripping hop-by-hop
// headers (well-known ones plus any named in the response `Connection` header).
isolated function buildResponse(byte[] buffer, int headerEnd, boolean chunked, int contentLength) returns http:Response {
    http:Response response = new;
    if headerEnd < 0 {
        response.statusCode = http:STATUS_BAD_GATEWAY;
        return response;
    }

    string|error headerText = string:fromBytes(buffer.slice(0, headerEnd));
    if headerText is error {
        response.statusCode = http:STATUS_BAD_GATEWAY;
        return response;
    }

    string[] lines = re `\r?\n`.split(headerText);

    // Status line, e.g. "HTTP/1.1 201 Created".
    int statusCode = http:STATUS_BAD_GATEWAY;
    if lines.length() > 0 {
        string[] statusParts = re ` `.split(lines[0].trim());
        if statusParts.length() >= 2 {
            int|error code = int:fromString(statusParts[1]);
            if code is int {
                statusCode = code;
            }
        }
    }

    // Collect Connection-listed hop-by-hop tokens first.
    string[] connTokens = [];
    foreach int i in 1 ..< lines.length() {
        int? colon = lines[i].indexOf(":");
        if colon is int && lines[i].substring(0, colon).trim().toLowerAscii() == "connection" {
            foreach string token in re `,`.split(lines[i].substring(colon + 1)) {
                connTokens.push(token.trim().toLowerAscii());
            }
        }
    }

    // Body.
    int bodyStart = headerEnd + 4;
    byte[] bodyBytes;
    if chunked {
        bodyBytes = decodeChunked(buffer, bodyStart);
    } else if contentLength >= 0 {
        int end = bodyStart + contentLength;
        bodyBytes = buffer.slice(bodyStart, end > buffer.length() ? buffer.length() : end);
    } else {
        bodyBytes = buffer.slice(bodyStart, buffer.length());
    }
    response.setBinaryPayload(bodyBytes);

    // End-to-end headers, preserving order and duplicates.
    foreach int i in 1 ..< lines.length() {
        string line = lines[i];
        int? colon = line.indexOf(":");
        if colon is () {
            continue;
        }
        string name = line.substring(0, colon).trim();
        string value = line.substring(colon + 1).trim();
        string lname = name.toLowerAscii();
        if RESPONSE_STRIP.indexOf(lname) != () || connTokens.indexOf(lname) != () {
            continue;
        }
        if lname == "content-type" {
            // Replaces the default type set by setBinaryPayload.
            response.setHeader(name, value);
        } else {
            response.addHeader(name, value);
        }
    }

    response.statusCode = statusCode;
    return response;
}
