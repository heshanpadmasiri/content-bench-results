import ballerina/http;
import ballerina/tcp;

type HeaderField record {|
    string name;
    string value;
|};

// Hop-by-hop headers per RFC 7230 that a proxy must never forward, plus Host
// and Content-Length which are recomputed for the outbound hop.
final readonly & string[] baseHopByHop = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade"
];

// Forwards the request to a backend origin over a raw TCP socket so no
// Connection header (or any other transport-injected hop-by-hop header) leaks
// to the backend. Returns the relayed response with hop-by-hop headers removed.
function forwardToBackend(string host, int port, http:Request inboundRequest, byte[] rawBody) returns http:Response|error {
    string[] requestDropList = buildRequestDropList(inboundRequest = inboundRequest);

    string requestHead = inboundRequest.method + " " + inboundRequest.rawPath + " HTTP/1.1\r\n";
    requestHead += "Host: " + host + ":" + port.toString() + "\r\n";
    requestHead += "Content-Length: " + rawBody.length().toString() + "\r\n";

    string[] headerNames = inboundRequest.getHeaderNames();
    foreach string headerName in headerNames {
        string lowerName = headerName.toLowerAscii();
        if requestDropList.indexOf(lowerName) is int {
            continue;
        }
        string[]|http:HeaderNotFoundError values = inboundRequest.getHeaders(headerName);
        if values is string[] {
            foreach string value in values {
                requestHead += headerName + ": " + value + "\r\n";
            }
        }
    }
    requestHead += "\r\n";

    byte[] requestBytes = requestHead.toBytes();
    requestBytes.push(...rawBody);

    tcp:Client socket = check new (host, port, timeout = 30, writeTimeout = 30);
    error? writeResult = socket->writeBytes(requestBytes);
    if writeResult is error {
        error? closeOnError = socket->close();
        if closeOnError is error {
        }
        return writeResult;
    }

    byte[] responseBuffer = [];
    int bodyStart = -1;
    int statusCode = 0;
    HeaderField[] responseHeaders = [];
    int contentLength = -1;
    boolean isChunked = false;

    while true {
        if bodyStart < 0 {
            int boundary = indexOfDoubleCrlf(buffer = responseBuffer);
            if boundary >= 0 {
                bodyStart = boundary;
                [int, HeaderField[]] parsed = check parseHead(headBytes = responseBuffer.slice(0, bodyStart));
                statusCode = parsed[0];
                responseHeaders = parsed[1];
                [int, boolean] framing = resolveFraming(headers = responseHeaders);
                contentLength = framing[0];
                isChunked = framing[1];
            }
        }

        if bodyStart >= 0 {
            if isChunked {
                if chunkedComplete(buffer = responseBuffer, bodyStart = bodyStart) {
                    break;
                }
            } else if contentLength >= 0 {
                if responseBuffer.length() >= bodyStart + contentLength {
                    break;
                }
            }
        }

        (readonly & byte[])|tcp:Error chunk = socket->readBytes();
        if chunk is tcp:Error {
            break;
        }
        responseBuffer.push(...chunk);
    }

    error? closeResult = socket->close();
    if closeResult is error {
    }

    if bodyStart < 0 {
        return error("malformed backend response");
    }

    byte[] responseBody;
    if isChunked {
        responseBody = check decodeChunked(buffer = responseBuffer, bodyStart = bodyStart);
    } else if contentLength >= 0 {
        int bodyEnd = bodyStart + contentLength;
        int actualEnd = bodyEnd <= responseBuffer.length() ? bodyEnd : responseBuffer.length();
        responseBody = responseBuffer.slice(bodyStart, actualEnd);
    } else {
        responseBody = responseBuffer.slice(bodyStart, responseBuffer.length());
    }

    return buildResponse(statusCode = statusCode, headers = responseHeaders, body = responseBody);
}

// Builds the set of header names (lowercase) that must not be forwarded to the
// backend: the base hop-by-hop set, Host, Content-Length, plus every token
// named in the inbound Connection header.
function buildRequestDropList(http:Request inboundRequest) returns string[] {
    string[] dropList = [...baseHopByHop];
    dropList.push("host");
    dropList.push("content-length");

    string[]|http:HeaderNotFoundError connectionValues = inboundRequest.getHeaders("connection");
    if connectionValues is string[] {
        foreach string connectionValue in connectionValues {
            string[] tokens = splitByComma(input = connectionValue);
            foreach string token in tokens {
                string cleaned = token.trim().toLowerAscii();
                if cleaned.length() > 0 {
                    dropList.push(cleaned);
                }
            }
        }
    }
    return dropList;
}

// Builds the relayed response, dropping hop-by-hop headers (base set,
// Content-Length, and every token named in the backend Connection header).
function buildResponse(int statusCode, HeaderField[] headers, byte[] body) returns http:Response {
    string[] dropList = [...baseHopByHop];
    dropList.push("content-length");

    foreach HeaderField header in headers {
        if header.name.toLowerAscii() == "connection" {
            string[] tokens = splitByComma(input = header.value);
            foreach string token in tokens {
                string cleaned = token.trim().toLowerAscii();
                if cleaned.length() > 0 {
                    dropList.push(cleaned);
                }
            }
        }
    }

    http:Response response = new;
    response.statusCode = statusCode;
    response.setBinaryPayload(body);

    string[] appliedNames = [];
    foreach HeaderField header in headers {
        string lowerName = header.name.toLowerAscii();
        if dropList.indexOf(lowerName) is int {
            continue;
        }
        if appliedNames.indexOf(lowerName) is int {
            response.addHeader(header.name, header.value);
        } else {
            response.setHeader(header.name, header.value);
            appliedNames.push(lowerName);
        }
    }
    return response;
}

// Determines response body framing: [contentLength, isChunked]. contentLength
// is -1 when absent.
function resolveFraming(HeaderField[] headers) returns [int, boolean] {
    int contentLength = -1;
    boolean isChunked = false;
    foreach HeaderField header in headers {
        string lowerName = header.name.toLowerAscii();
        if lowerName == "content-length" {
            int|error parsed = int:fromString(header.value.trim());
            if parsed is int {
                contentLength = parsed;
            }
        } else if lowerName == "transfer-encoding" {
            if header.value.toLowerAscii().includes("chunked") {
                isChunked = true;
            }
        }
    }
    return [contentLength, isChunked];
}

// Parses the status line and headers from the head bytes (everything up to and
// including the blank-line terminator).
function parseHead(byte[] headBytes) returns [int, HeaderField[]]|error {
    string headText = check string:fromBytes(headBytes);
    string[] lines = splitByCrlf(input = headText);
    if lines.length() == 0 {
        return error("empty response head");
    }

    string statusLine = lines[0];
    int? firstSpace = statusLine.indexOf(" ");
    if firstSpace is () {
        return error("malformed status line");
    }
    string afterVersion = statusLine.substring(firstSpace + 1);
    int? secondSpace = afterVersion.indexOf(" ");
    string codeText = secondSpace is int ? afterVersion.substring(0, secondSpace) : afterVersion;
    int statusCode = check int:fromString(codeText.trim());

    HeaderField[] headers = [];
    int index = 1;
    while index < lines.length() {
        string line = lines[index];
        if line.trim().length() == 0 {
            break;
        }
        int? colon = line.indexOf(":");
        if colon is int {
            string name = line.substring(0, colon).trim();
            string value = line.substring(colon + 1).trim();
            headers.push({name: name, value: value});
        }
        index += 1;
    }
    return [statusCode, headers];
}

// Returns the index just past the first CRLFCRLF sequence, or -1 if absent.
function indexOfDoubleCrlf(byte[] buffer) returns int {
    int length = buffer.length();
    int index = 0;
    while index + 3 < length {
        if buffer[index] == 13 && buffer[index + 1] == 10 && buffer[index + 2] == 13 && buffer[index + 3] == 10 {
            return index + 4;
        }
        index += 1;
    }
    return -1;
}

// Returns the index of the CR in the first CRLF at or after `fromIndex`.
function findCrlf(byte[] buffer, int fromIndex) returns int? {
    int length = buffer.length();
    int index = fromIndex;
    while index + 1 < length {
        if buffer[index] == 13 && buffer[index + 1] == 10 {
            return index;
        }
        index += 1;
    }
    return ();
}

// Detects whether a chunked body has reached its zero-length terminator.
function chunkedComplete(byte[] buffer, int bodyStart) returns boolean {
    byte[] terminator = [48, 13, 10, 13, 10];
    int length = buffer.length();
    int index = bodyStart;
    while index + terminator.length() <= length {
        boolean matched = true;
        int offset = 0;
        while offset < terminator.length() {
            if buffer[index + offset] != terminator[offset] {
                matched = false;
                break;
            }
            offset += 1;
        }
        if matched {
            return true;
        }
        index += 1;
    }
    return false;
}

// Decodes a chunked transfer-encoded body into its raw bytes.
function decodeChunked(byte[] buffer, int bodyStart) returns byte[]|error {
    byte[] decoded = [];
    int length = buffer.length();
    int position = bodyStart;
    while position < length {
        int? crlf = findCrlf(buffer, position);
        if crlf is () {
            break;
        }
        string sizeLine = check string:fromBytes(buffer.slice(position, crlf));
        int? semicolon = sizeLine.indexOf(";");
        string hexPart = semicolon is int ? sizeLine.substring(0, semicolon) : sizeLine;
        int chunkSize = check parseHex(hexText = hexPart);
        int dataStart = crlf + 2;
        if chunkSize == 0 {
            break;
        }
        int dataEnd = dataStart + chunkSize;
        if dataEnd > length {
            break;
        }
        byte[] slice = buffer.slice(dataStart, dataEnd);
        decoded.push(...slice);
        position = dataEnd + 2;
    }
    return decoded;
}

// Parses a hexadecimal string into an int.
function parseHex(string hexText) returns int|error {
    string digits = "0123456789abcdef";
    string normalized = hexText.trim().toLowerAscii();
    if normalized.length() == 0 {
        return error("empty hex value");
    }
    int value = 0;
    int index = 0;
    while index < normalized.length() {
        string character = normalized.substring(index, index + 1);
        int? digit = digits.indexOf(character);
        if digit is () {
            return error("invalid hex digit");
        }
        value = value * 16 + digit;
        index += 1;
    }
    return value;
}

// Splits a string on comma.
function splitByComma(string input) returns string[] {
    string[] parts = [];
    string remaining = input;
    int? comma = remaining.indexOf(",");
    while comma is int {
        parts.push(remaining.substring(0, comma));
        remaining = remaining.substring(comma + 1);
        comma = remaining.indexOf(",");
    }
    parts.push(remaining);
    return parts;
}

// Splits a string on CRLF.
function splitByCrlf(string input) returns string[] {
    string[] lines = [];
    string remaining = input;
    int? crlf = remaining.indexOf("\r\n");
    while crlf is int {
        lines.push(remaining.substring(0, crlf));
        remaining = remaining.substring(crlf + 2);
        crlf = remaining.indexOf("\r\n");
    }
    if remaining.length() > 0 {
        lines.push(remaining);
    }
    return lines;
}
