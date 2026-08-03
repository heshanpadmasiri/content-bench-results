import ballerina/http;
import ballerina/tcp;

// Standard hop-by-hop headers (RFC 7230 §6.1) plus `Host`, `Content-Length` and
// `Transfer-Encoding`, none of which are relayed end-to-end. Names are
// lower-cased for matching. `Date`/`Server` are also excluded on the response
// path so the router's own listener generates them (avoiding duplicates).
final readonly & string[] hopByHopHeaders = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "http2-settings",
    "host",
    "content-length"
];

// Parse an origin like "http://127.0.0.1:54521" into [host, port].
isolated function parseOrigin(string url) returns [string, int] & readonly|error {
    string rest = url;
    if rest.startsWith("http://") {
        rest = rest.substring(7);
    } else if rest.startsWith("https://") {
        rest = rest.substring(8);
    }
    int? slash = rest.indexOf("/");
    if slash is int {
        rest = rest.substring(0, slash);
    }
    int? colon = rest.indexOf(":");
    if colon is () {
        return error(string `origin '${url}' is missing a port`);
    }
    string host = rest.substring(0, colon);
    int port = check int:fromString(rest.substring(colon + 1));
    return [host, port];
}

// Tokens named within a set of `Connection` header values. Each such token is a
// hop-by-hop header that must be removed alongside `Connection` itself.
isolated function connectionTokens(string[] connectionValues) returns string[] {
    string[] tokens = [];
    foreach string value in connectionValues {
        foreach string token in re `,`.split(value) {
            string trimmed = token.trim().toLowerAscii();
            if trimmed.length() > 0 {
                tokens.push(trimmed);
            }
        }
    }
    return tokens;
}

// Validate the request body against the router's input schema and return the
// selected message type ("order" | "invoice"). Returns () when the body is not
// a JSON object, is missing `messageType`, or `messageType` is not one of the
// permitted enum values. No backend is contacted for a () result.
isolated function classify(byte[] rawBody) returns string? {
    string|error bodyStr = string:fromBytes(rawBody);
    if bodyStr is error {
        return ();
    }
    json|error payload = bodyStr.fromJsonString();
    if payload !is map<json> {
        return ();
    }
    json messageType = payload["messageType"];
    if messageType is string && (messageType == "order" || messageType == "invoice") {
        return messageType;
    }
    return ();
}

// Forward the inbound request to `host:port` over a raw HTTP/1.1 connection,
// preserving method, path, query, raw body and end-to-end request headers while
// emitting no hop-by-hop header (notably no Connection). The backend response is
// parsed and relayed with its status and body exactly and only its end-to-end
// headers (hop-by-hop headers named by the backend's Connection header, and the
// header itself, are stripped).
isolated function forwardRequest(string host, int port, http:Request req, byte[] body)
        returns http:Response|error {

    // --- Build the outbound request head (no Connection / hop-by-hop) ---
    string[] reqConnTokens = [];
    string[]|error reqConn = req.getHeaders("connection");
    if reqConn is string[] {
        reqConnTokens = connectionTokens(reqConn);
    }

    string head = string `${req.method} ${req.rawPath} HTTP/1.1` + "\r\n";
    head += string `Host: ${host}:${port}` + "\r\n";
    foreach string name in req.getHeaderNames() {
        string lowerName = name.toLowerAscii();
        if hopByHopHeaders.indexOf(lowerName) != () || reqConnTokens.indexOf(lowerName) != () {
            continue;
        }
        string[]|error values = req.getHeaders(name);
        if values is string[] {
            foreach string value in values {
                head += string `${name}: ${value}` + "\r\n";
            }
        }
    }
    head += string `Content-Length: ${body.length()}` + "\r\n\r\n";

    byte[] requestBytes = head.toBytes();
    requestBytes.push(...body);

    // --- Send over TCP and read the raw response ---
    tcp:Client socket = check new (host, port);
    do {
        check socket->writeBytes(requestBytes);

        byte[] buffer = [];
        int? headerEnd = ();
        while headerEnd is () {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                break;
            }
            buffer.push(...chunk);
            headerEnd = indexOfHeaderEnd(buffer);
        }
        if headerEnd is () {
            return error("backend closed connection before sending complete headers");
        }

        string headSection = check string:fromBytes(buffer.slice(0, headerEnd));
        string[] lines = re `\n`.split(headSection);

        // Status line, e.g. "HTTP/1.1 201 Created".
        string[] statusParts = re ` `.split(lines[0].trim());
        if statusParts.length() < 2 {
            return error("malformed status line from backend");
        }
        int statusCode = check int:fromString(statusParts[1]);

        // Parse response headers, tracking framing and hop-by-hop tokens.
        [string, string][] respHeaders = [];
        int contentLength = -1;
        boolean chunked = false;
        string[] respConnValues = [];
        int i = 1;
        while i < lines.length() {
            string line = lines[i];
            i += 1;
            int? sep = line.indexOf(":");
            if sep is () {
                continue;
            }
            string name = line.substring(0, sep).trim();
            string value = line.substring(sep + 1).trim();
            string lowerName = name.toLowerAscii();
            if lowerName == "content-length" {
                contentLength = check int:fromString(value);
            } else if lowerName == "transfer-encoding" {
                chunked = value.toLowerAscii().includes("chunked");
            } else if lowerName == "connection" {
                respConnValues.push(value);
            }
            respHeaders.push([name, value]);
        }

        // --- Read the response body per framing ---
        int bodyStart = headerEnd + 4;
        byte[] responseBody;
        if chunked {
            responseBody = check readChunkedBody(socket, buffer, bodyStart);
        } else if contentLength >= 0 {
            int total = bodyStart + contentLength;
            while buffer.length() < total {
                byte[]|tcp:Error chunk = socket->readBytes();
                if chunk is tcp:Error {
                    break;
                }
                buffer.push(...chunk);
            }
            int end = buffer.length() < total ? buffer.length() : total;
            responseBody = buffer.slice(bodyStart, end);
        } else {
            // No explicit framing: read until the peer closes.
            while true {
                byte[]|tcp:Error chunk = socket->readBytes();
                if chunk is tcp:Error {
                    break;
                }
                buffer.push(...chunk);
            }
            responseBody = buffer.slice(bodyStart);
        }

        // --- Build the relayed response, stripping hop-by-hop headers ---
        string[] respConnTokens = connectionTokens(respConnValues);
        http:Response response = new;
        response.statusCode = statusCode;
        response.setBinaryPayload(responseBody);
        foreach [string, string] [name, value] in respHeaders {
            string lowerName = name.toLowerAscii();
            if lowerName == "date" || lowerName == "server" {
                continue;
            }
            if hopByHopHeaders.indexOf(lowerName) != () || respConnTokens.indexOf(lowerName) != () {
                continue;
            }
            response.setHeader(name, value);
        }
        check socket->close();
        return response;
    } on fail error e {
        error? closeResult = socket->close();
        if closeResult is error {
            // best-effort close
        }
        return e;
    }
}

// Locate the CRLF-CRLF that terminates the header section; returns its start
// index (the index of the first CR) or () if not yet present.
isolated function indexOfHeaderEnd(byte[] buffer) returns int? {
    int n = buffer.length();
    int i = 0;
    while i + 3 < n {
        if buffer[i] == 13 && buffer[i + 1] == 10 && buffer[i + 2] == 13 && buffer[i + 3] == 10 {
            return i;
        }
        i += 1;
    }
    return ();
}

// Decode a chunked-transfer-encoded body starting at `bodyStart` in `buffer`,
// reading more from the socket as needed.
isolated function readChunkedBody(tcp:Client socket, byte[] initial, int bodyStart)
        returns byte[]|error {
    byte[] buffer = initial;
    byte[] decoded = [];
    int pos = bodyStart;
    while true {
        // Ensure a full chunk-size line (terminated by CRLF) is available.
        int? lineEndOpt = indexOfCrlf(buffer, pos);
        while lineEndOpt is () {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                return error("connection closed mid-chunk-size");
            }
            buffer.push(...chunk);
            lineEndOpt = indexOfCrlf(buffer, pos);
        }
        int lineEnd = <int>lineEndOpt;
        string sizeLine = check string:fromBytes(buffer.slice(pos, lineEnd));
        int? semi = sizeLine.indexOf(";");
        string hex = (semi is int ? sizeLine.substring(0, semi) : sizeLine).trim();
        int size = check parseHex(hex);
        pos = lineEnd + 2;
        if size == 0 {
            break;
        }
        int chunkEnd = pos + size;
        while buffer.length() < chunkEnd + 2 {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                return error("connection closed mid-chunk-data");
            }
            buffer.push(...chunk);
        }
        decoded.push(...buffer.slice(pos, chunkEnd));
        pos = chunkEnd + 2; // skip trailing CRLF
    }
    return decoded;
}

// Index of the CR in the next CRLF at or after `fromIndex`, or () if not present.
isolated function indexOfCrlf(byte[] buffer, int fromIndex) returns int? {
    int n = buffer.length();
    int i = fromIndex;
    while i + 1 < n {
        if buffer[i] == 13 && buffer[i + 1] == 10 {
            return i;
        }
        i += 1;
    }
    return ();
}

isolated function parseHex(string hex) returns int|error {
    int value = 0;
    foreach string:Char c in hex {
        int digit;
        if c >= "0" && c <= "9" {
            digit = c.toCodePointInt() - 48;
        } else if c >= "a" && c <= "f" {
            digit = c.toCodePointInt() - 87;
        } else if c >= "A" && c <= "F" {
            digit = c.toCodePointInt() - 55;
        } else {
            return error(string `invalid hex digit '${c}'`);
        }
        value = value * 16 + digit;
    }
    return value;
}
