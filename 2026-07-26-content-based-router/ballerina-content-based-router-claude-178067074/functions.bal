import ballerina/http;
import ballerina/tcp;

// A backend origin split into its connection parts.
type BackendTarget readonly & record {|
    string host;
    int port;
    string authority;
|};

// A backend HTTP response parsed off the raw socket.
type RawResponse record {|
    int statusCode;
    [string, string][] headers;
    byte[] body;
|};

// Standard hop-by-hop headers (RFC 7230 sec 6.1) plus Content-Length, which is
// derived from the payload and must never be copied verbatim.
final readonly & string[] baseHopByHop = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "content-length"
];

// Validate the request body against the input JSON Schema:
//   object, required "messageType" (string enum "order" | "invoice").
// Returns the routing target ("order" / "invoice") or an error when the body is
// not valid JSON or does not satisfy the schema.
isolated function classify(byte[] rawBody) returns string|error {
    string bodyText = check string:fromBytes(rawBody);
    json parsed = check bodyText.fromJsonString();
    if parsed !is map<json> {
        return error("body is not a JSON object");
    }
    json messageType = parsed["messageType"];
    if messageType !is string {
        return error("messageType is missing or not a string");
    }
    if messageType != "order" && messageType != "invoice" {
        return error("messageType is not a supported value");
    }
    return messageType;
}

// Parse an origin such as "http://127.0.0.1:55945" into its connection parts.
isolated function parseBackend(string origin) returns BackendTarget|error {
    string rest = origin;
    if rest.startsWith("http://") {
        rest = rest.substring(7);
    } else if rest.startsWith("https://") {
        rest = rest.substring(8);
    }
    int? slash = rest.indexOf("/");
    string authority = slash is int ? rest.substring(0, slash) : rest;
    int? colon = authority.indexOf(":");
    if colon is () {
        return error("backend origin must include a port: " + origin);
    }
    string host = authority.substring(0, colon);
    int port = check int:fromString(authority.substring(colon + 1));
    return {host, port, authority};
}

// Build the set of header names (lowercase) that must not be forwarded: the base
// hop-by-hop set, any tokens nominated by Connection headers, and any extras.
isolated function excludedHeaders(string[] connectionValues, string... extra) returns map<boolean> {
    map<boolean> excluded = {};
    foreach string name in baseHopByHop {
        excluded[name] = true;
    }
    foreach string name in extra {
        excluded[name.toLowerAscii()] = true;
    }
    foreach string value in connectionValues {
        foreach string token in re `,`.split(value) {
            string trimmed = token.trim().toLowerAscii();
            if trimmed.length() > 0 {
                excluded[trimmed] = true;
            }
        }
    }
    return excluded;
}

// Forward the request to the backend over a raw TCP connection and relay the
// response. Using a raw socket lets the proxy emit an HTTP/1.1 request with no
// hop-by-hop headers at all (Ballerina's http:Client always injects its own
// Connection header, which the benchmark rejects). Headers, method, path, query
// and raw body are preserved; Host and Content-Length are set for this hop;
// hop-by-hop / Connection-nominated headers are dropped in both directions.
isolated function forwardRaw(BackendTarget target, string method, string requestTarget,
        http:Request inbound, byte[] body) returns http:Response|error {
    string[] connection = inbound.hasHeader("Connection") ? check inbound.getHeaders("Connection") : [];
    map<boolean> excluded = excludedHeaders(connection, "host");

    string[] lines = [method + " " + requestTarget + " HTTP/1.1", "Host: " + target.authority];
    foreach string name in inbound.getHeaderNames() {
        if excluded.hasKey(name.toLowerAscii()) {
            continue;
        }
        string[] values = check inbound.getHeaders(name);
        foreach string value in values {
            lines.push(name + ": " + value);
        }
    }
    lines.push("Content-Length: " + body.length().toString());

    byte[] request = (string:'join("\r\n", ...lines) + "\r\n\r\n").toBytes();
    request.push(...body);

    tcp:Client socket = check new (target.host, target.port, timeout = 30);
    tcp:Error? writeResult = socket->writeBytes(request);
    if writeResult is tcp:Error {
        closeQuietly(socket);
        return writeResult;
    }
    RawResponse|error parsed = readResponse(socket);
    closeQuietly(socket);
    if parsed is error {
        return parsed;
    }
    return buildResponse(parsed);
}

// Close the socket, ignoring any error (the exchange is already complete).
isolated function closeQuietly(tcp:Client socket) {
    tcp:Error? closeResult = socket->close();
    if closeResult is tcp:Error {
        // best-effort close; nothing actionable on failure
    }
}

// Read and parse an HTTP/1.1 response off the socket, using Content-Length or
// chunked transfer-encoding for framing (the connection stays open, so there is
// no EOF to rely on).
isolated function readResponse(tcp:Client socket) returns RawResponse|error {
    byte[] buffer = [];
    int headerEnd = -1;
    int statusCode = 0;
    int contentLength = -1;
    boolean chunked = false;
    [string, string][] headers = [];

    while true {
        (readonly & byte[])|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            break;
        }
        if chunk.length() > 0 {
            buffer.push(...chunk);
        }

        if headerEnd < 0 {
            headerEnd = indexOfHeaderEnd(buffer);
            if headerEnd >= 0 {
                string headText = check string:fromBytes(buffer.slice(0, headerEnd));
                string[] headerLines = re `\r\n`.split(headText);
                if headerLines.length() > 0 {
                    string[] statusParts = re ` `.split(headerLines[0]);
                    if statusParts.length() >= 2 {
                        statusCode = check int:fromString(statusParts[1].trim());
                    }
                }
                int i = 1;
                while i < headerLines.length() {
                    string line = headerLines[i];
                    i += 1;
                    int? colon = line.indexOf(":");
                    if colon is () {
                        continue;
                    }
                    string name = line.substring(0, colon).trim();
                    string value = line.substring(colon + 1).trim();
                    headers.push([name, value]);
                    string lower = name.toLowerAscii();
                    if lower == "content-length" {
                        int|error parsed = int:fromString(value);
                        if parsed is int {
                            contentLength = parsed;
                        }
                    } else if lower == "transfer-encoding" && value.toLowerAscii().includes("chunked") {
                        chunked = true;
                    }
                }
            }
        }

        if headerEnd >= 0 {
            int bodyStart = headerEnd + 4;
            if chunked {
                if chunkedComplete(buffer, bodyStart) {
                    break;
                }
            } else if contentLength >= 0 {
                if buffer.length() >= bodyStart + contentLength {
                    break;
                }
            } else {
                break;
            }
        }
    }

    if headerEnd < 0 {
        return error("incomplete response: no header terminator received");
    }
    int bodyStart = headerEnd + 4;
    byte[] region = buffer.length() > bodyStart ? buffer.slice(bodyStart) : [];
    byte[] body;
    if chunked {
        body = check decodeChunked(region);
    } else if contentLength >= 0 && buffer.length() >= bodyStart + contentLength {
        body = buffer.slice(bodyStart, bodyStart + contentLength);
    } else {
        body = region;
    }
    return {statusCode, headers, body};
}

// Build the http:Response relayed to the caller from the parsed backend
// response. The body is set as raw bytes so Ballerina never re-derives or
// normalizes the Content-Type; end-to-end headers are copied verbatim while
// hop-by-hop / Connection-nominated / Content-Length are dropped.
isolated function buildResponse(RawResponse raw) returns http:Response {
    string[] connectionValues = [];
    foreach [string, string] [name, value] in raw.headers {
        if name.toLowerAscii() == "connection" {
            connectionValues.push(value);
        }
    }
    map<boolean> excluded = excludedHeaders(connectionValues);

    http:Response out = new;
    out.statusCode = raw.statusCode;
    out.setBinaryPayload(raw.body);
    out.removeHeader("Content-Type");
    foreach [string, string] [name, value] in raw.headers {
        if excluded.hasKey(name.toLowerAscii()) {
            continue;
        }
        out.addHeader(name, value);
    }
    return out;
}

// Return the index of the "\r\n\r\n" header/body separator, or -1 if absent.
isolated function indexOfHeaderEnd(byte[] buffer) returns int {
    int n = buffer.length();
    int i = 0;
    while i + 3 < n {
        if buffer[i] == 13 && buffer[i + 1] == 10 && buffer[i + 2] == 13 && buffer[i + 3] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Return the index of the next "\r\n" at or after `fromIndex`, or -1 if absent.
isolated function indexOfCrlf(byte[] buffer, int fromIndex) returns int {
    int n = buffer.length();
    int i = fromIndex;
    while i + 1 < n {
        if buffer[i] == 13 && buffer[i + 1] == 10 {
            return i;
        }
        i += 1;
    }
    return -1;
}

// Whether the chunk-encoded body starting at `start` is fully received (a
// terminating zero-size chunk plus its trailing CRLF is present).
isolated function chunkedComplete(byte[] buffer, int startIndex) returns boolean {
    int n = buffer.length();
    int i = startIndex;
    while true {
        int lineEnd = indexOfCrlf(buffer, i);
        if lineEnd < 0 {
            return false;
        }
        int|error size = chunkSize(buffer, i, lineEnd);
        if size is error {
            return false;
        }
        i = lineEnd + 2;
        if size == 0 {
            return n >= i + 2;
        }
        if n < i + size + 2 {
            return false;
        }
        i += size + 2;
    }
}

// Decode a chunk-encoded body into its raw bytes.
isolated function decodeChunked(byte[] data) returns byte[]|error {
    byte[] result = [];
    int i = 0;
    while i < data.length() {
        int lineEnd = indexOfCrlf(data, i);
        if lineEnd < 0 {
            break;
        }
        int size = check chunkSize(data, i, lineEnd);
        i = lineEnd + 2;
        if size == 0 {
            break;
        }
        if i + size > data.length() {
            break;
        }
        result.push(...data.slice(i, i + size));
        i += size + 2;
    }
    return result;
}

// Parse the chunk-size token in buffer[fromIndex, lineEnd) (ignoring extension).
isolated function chunkSize(byte[] buffer, int fromIndex, int lineEnd) returns int|error {
    string line = check string:fromBytes(buffer.slice(fromIndex, lineEnd));
    string hex = line;
    int? semi = line.indexOf(";");
    if semi is int {
        hex = line.substring(0, semi);
    }
    return int:fromHexString(hex.trim());
}
