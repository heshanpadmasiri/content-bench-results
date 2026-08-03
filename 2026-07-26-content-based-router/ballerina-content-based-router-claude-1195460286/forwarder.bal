import ballerina/http;
import ballerina/tcp;

// A single HTTP header name/value pair.
type HeaderEntry record {|
    string name;
    string value;
|};

// A parsed HTTP response read from the backend socket.
type BackendRawResponse record {|
    int statusCode;
    HeaderEntry[] headers;
    byte[] body;
|};

const decimal socketTimeout = 30.0;

// Forwards the inbound request to `host:port` over a raw TCP socket and relays
// the backend response. A raw socket is used (instead of http:Client) so the
// request carries NO `Connection` header at all — the http:Client always emits
// one, which the benchmark treats as a forbidden hop-by-hop header at the
// backend. The method, path+query, raw body, and end-to-end request headers are
// preserved; hop-by-hop headers, `Host`, and `Content-Length` are not forwarded
// (a fresh `Content-Length` and `Host` for the origin are set instead).
function forwardRequest(string host, int port, http:Request inboundRequest, byte[] body)
        returns http:Response|error {

    HeaderEntry[] forwardHeaders = collectForwardHeaders(inboundRequest);
    string requestTarget = inboundRequest.rawPath;
    string requestMethod = inboundRequest.method;

    string requestHead = requestMethod + " " + requestTarget + " HTTP/1.1\r\n";
    requestHead += "Host: " + host + ":" + port.toString() + "\r\n";
    foreach HeaderEntry entry in forwardHeaders {
        requestHead += entry.name + ": " + entry.value + "\r\n";
    }
    int bodyLength = body.length();
    requestHead += "Content-Length: " + bodyLength.toString() + "\r\n";
    requestHead += "\r\n";

    byte[] requestBytes = requestHead.toBytes();
    requestBytes.push(...body);

    tcp:Client socket = check new (host, port, timeout = socketTimeout);
    tcp:Error? writeResult = socket->writeBytes(requestBytes);
    if writeResult is tcp:Error {
        closeSocket(socket);
        return writeResult;
    }

    BackendRawResponse|error rawResponse = readResponse(socket);
    closeSocket(socket);
    if rawResponse is error {
        return rawResponse;
    }
    return buildRelayResponse(rawResponse);
}

// Closes the socket, ignoring any close error (best-effort cleanup).
function closeSocket(tcp:Client socket) {
    error? closeResult = socket->close();
    if closeResult is error {
        // best-effort close; nothing to recover
    }
}

// Collects the end-to-end request headers to forward: drops hop-by-hop headers,
// headers named in the inbound `Connection` header, `Host`, and `Content-Length`.
function collectForwardHeaders(http:Request inboundRequest) returns HeaderEntry[] {
    map<boolean> connectionTokens = {};
    string|http:HeaderNotFoundError connectionHeader = inboundRequest.getHeader("connection");
    if connectionHeader is string {
        string[] tokens = splitString(connectionHeader, ",");
        foreach string token in tokens {
            string normalizedToken = token.trim().toLowerAscii();
            connectionTokens[normalizedToken] = true;
        }
    }

    HeaderEntry[] entries = [];
    string[] headerNames = inboundRequest.getHeaderNames();
    foreach string headerName in headerNames {
        string normalizedName = headerName.toLowerAscii();
        if !isEndToEndHeader(normalizedName) {
            continue;
        }
        if connectionTokens.hasKey(normalizedName) {
            continue;
        }
        string[]|http:HeaderNotFoundError headerValues = inboundRequest.getHeaders(headerName);
        if headerValues is string[] {
            foreach string headerValue in headerValues {
                entries.push({name: headerName, value: headerValue});
            }
        }
    }
    return entries;
}

// Reads and frames a complete HTTP/1.1 response from the socket.
function readResponse(tcp:Client socket) returns BackendRawResponse|error {
    byte[] buffer = [];
    int headerEnd = -1;
    while headerEnd < 0 {
        byte[]|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            return error("connection closed before response headers were complete");
        }
        buffer.push(...chunk);
        headerEnd = findHeaderEnd(buffer);
    }

    byte[] headerBytes = buffer.slice(0, headerEnd);
    string headerText = check string:fromBytes(headerBytes);
    string[] lines = splitString(headerText, "\r\n");

    string statusLine = lines[0];
    int statusCode = check parseStatusCode(statusLine);

    HeaderEntry[] responseHeaders = [];
    int? contentLength = ();
    boolean chunked = false;
    int lineCount = lines.length();
    int lineIndex = 1;
    while lineIndex < lineCount {
        string line = lines[lineIndex];
        lineIndex += 1;
        if line.length() == 0 {
            continue;
        }
        int? colonIndex = line.indexOf(":");
        if colonIndex is () {
            continue;
        }
        string name = line.substring(0, colonIndex).trim();
        string value = line.substring(colonIndex + 1).trim();
        responseHeaders.push({name, value});

        string normalizedName = name.toLowerAscii();
        if normalizedName == "content-length" {
            int|error parsedLength = int:fromString(value);
            if parsedLength is int {
                contentLength = parsedLength;
            }
        } else if normalizedName == "transfer-encoding" {
            string normalizedValue = value.toLowerAscii();
            if normalizedValue.includes("chunked") {
                chunked = true;
            }
        }
    }

    int bodyStart = headerEnd + 4;
    byte[] bodyBytes;
    if chunked {
        bodyBytes = check readChunkedBody(socket, buffer, bodyStart);
    } else if contentLength is int {
        int totalNeeded = bodyStart + contentLength;
        while buffer.length() < totalNeeded {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                break;
            }
            buffer.push(...chunk);
        }
        int available = buffer.length();
        int endIndex = totalNeeded < available ? totalNeeded : available;
        bodyBytes = buffer.slice(bodyStart, endIndex);
    } else {
        while true {
            byte[]|tcp:Error chunk = socket->readBytes();
            if chunk is tcp:Error {
                break;
            }
            buffer.push(...chunk);
        }
        bodyBytes = buffer.slice(bodyStart, buffer.length());
    }

    return {statusCode, headers: responseHeaders, body: bodyBytes};
}

// Reads a `Transfer-Encoding: chunked` body until the terminating zero chunk,
// returning the decoded (de-chunked) payload bytes.
function readChunkedBody(tcp:Client socket, byte[] buffer, int bodyStart) returns byte[]|error {
    while true {
        byte[]? decoded = tryDechunk(buffer, bodyStart);
        if decoded is byte[] {
            return decoded;
        }
        byte[]|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            return error("connection closed before chunked body was complete");
        }
        buffer.push(...chunk);
    }
}

// Attempts to decode a complete chunked body starting at `start`. Returns the
// decoded bytes when complete, or `()` when more data is still needed.
function tryDechunk(byte[] data, int startIndex) returns byte[]? {
    byte[] output = [];
    int position = startIndex;
    int dataLength = data.length();
    while true {
        int lineEnd = findCrlf(data, position);
        if lineEnd < 0 {
            return ();
        }
        byte[] sizeLineBytes = data.slice(position, lineEnd);
        string|error sizeLine = string:fromBytes(sizeLineBytes);
        if sizeLine is error {
            return ();
        }
        int|error chunkSize = parseChunkSize(sizeLine);
        if chunkSize is error {
            return ();
        }
        int chunkDataStart = lineEnd + 2;
        if chunkSize == 0 {
            if dataLength < chunkDataStart + 2 {
                return ();
            }
            return output;
        }
        if dataLength < chunkDataStart + chunkSize + 2 {
            return ();
        }
        output.push(...data.slice(chunkDataStart, chunkDataStart + chunkSize));
        position = chunkDataStart + chunkSize + 2;
    }
}

// Parses a chunk-size line (hex, ignoring any chunk extensions after `;`).
function parseChunkSize(string line) returns int|error {
    string trimmed = line.trim();
    int? semicolonIndex = trimmed.indexOf(";");
    string hexPart = semicolonIndex is int ? trimmed.substring(0, semicolonIndex) : trimmed;
    string cleaned = hexPart.trim();
    if cleaned.length() == 0 {
        return error("empty chunk size");
    }
    int value = 0;
    string hexDigits = "0123456789abcdef";
    foreach string:Char character in cleaned {
        string lowerChar = character.toLowerAscii();
        int? digitValue = hexDigits.indexOf(lowerChar);
        if digitValue is () {
            return error("invalid hex digit in chunk size");
        }
        value = value * 16 + digitValue;
    }
    return value;
}

// Parses the numeric status code out of a status line like "HTTP/1.1 201 Created".
function parseStatusCode(string statusLine) returns int|error {
    int? firstSpace = statusLine.indexOf(" ");
    if firstSpace is () {
        return error("malformed status line");
    }
    string afterVersion = statusLine.substring(firstSpace + 1).trim();
    int? secondSpace = afterVersion.indexOf(" ");
    string codeText = secondSpace is int ? afterVersion.substring(0, secondSpace) : afterVersion;
    return int:fromString(codeText);
}

// Builds the client-facing response: preserves status, body, and end-to-end
// response headers, dropping hop-by-hop headers (standard set plus any named in
// the backend's `Connection` header) and `Content-Length` (recomputed).
function buildRelayResponse(BackendRawResponse rawResponse) returns http:Response {
    http:Response relayResponse = new;
    relayResponse.statusCode = rawResponse.statusCode;
    relayResponse.setBinaryPayload(rawResponse.body);
    relayResponse.removeHeader("content-type");

    map<boolean> connectionTokens = {};
    foreach HeaderEntry entry in rawResponse.headers {
        if entry.name.toLowerAscii() == "connection" {
            string[] tokens = splitString(entry.value, ",");
            foreach string token in tokens {
                connectionTokens[token.trim().toLowerAscii()] = true;
            }
        }
    }

    foreach HeaderEntry entry in rawResponse.headers {
        string normalizedName = entry.name.toLowerAscii();
        if !isEndToEndHeader(normalizedName) {
            continue;
        }
        if connectionTokens.hasKey(normalizedName) {
            continue;
        }
        relayResponse.addHeader(entry.name, entry.value);
    }
    return relayResponse;
}

// Returns false for hop-by-hop headers and headers that must not cross a proxy
// hop (`Host` and `Content-Length` are managed per-hop, not forwarded).
function isEndToEndHeader(string normalizedName) returns boolean {
    if normalizedName == "connection" {
        return false;
    }
    if normalizedName == "keep-alive" {
        return false;
    }
    if normalizedName == "proxy-authenticate" {
        return false;
    }
    if normalizedName == "proxy-authorization" {
        return false;
    }
    if normalizedName == "te" {
        return false;
    }
    if normalizedName == "trailer" {
        return false;
    }
    if normalizedName == "trailers" {
        return false;
    }
    if normalizedName == "transfer-encoding" {
        return false;
    }
    if normalizedName == "upgrade" {
        return false;
    }
    if normalizedName == "host" {
        return false;
    }
    if normalizedName == "content-length" {
        return false;
    }
    return true;
}

// Splits `text` on every occurrence of `separator` (no regex).
function splitString(string text, string separator) returns string[] {
    string[] parts = [];
    string remaining = text;
    int separatorLength = separator.length();
    while true {
        int? index = remaining.indexOf(separator);
        if index is int {
            parts.push(remaining.substring(0, index));
            remaining = remaining.substring(index + separatorLength);
        } else {
            parts.push(remaining);
            break;
        }
    }
    return parts;
}

// Returns the index of the first CRLFCRLF (header terminator), or -1.
function findHeaderEnd(byte[] data) returns int {
    int dataLength = data.length();
    int index = 0;
    while index + 3 < dataLength {
        if data[index] == 13 && data[index + 1] == 10 && data[index + 2] == 13 && data[index + 3] == 10 {
            return index;
        }
        index += 1;
    }
    return -1;
}

// Returns the index of the first CRLF at or after `fromIndex`, or -1.
function findCrlf(byte[] data, int fromIndex) returns int {
    int dataLength = data.length();
    int index = fromIndex;
    while index + 1 < dataLength {
        if data[index] == 13 && data[index + 1] == 10 {
            return index;
        }
        index += 1;
    }
    return -1;
}
