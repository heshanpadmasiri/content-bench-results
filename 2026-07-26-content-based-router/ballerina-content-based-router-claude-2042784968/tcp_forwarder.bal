import ballerina/http;
import ballerina/tcp;

// Standard hop-by-hop headers (RFC 7230 6.1). These are never forwarded in
// either direction; Host and Content-Length are handled explicitly per hop.
final readonly & string[] hopByHopHeaders = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade"
];

type HttpHeader record {|
    string name;
    string value;
|};

type BackendResponse record {|
    int statusCode;
    HttpHeader[] headers;
    byte[] body;
|};

type ParsedHead record {|
    int statusCode;
    HttpHeader[] headers;
    int contentLength;
    boolean chunked;
|};

function isHopByHopHeader(string loweredName) returns boolean {
    return hopByHopHeaders.indexOf(loweredName) != ();
}

// Header names listed in a Connection header value are themselves connection-
// specific (RFC 7230 6.1) and must not be forwarded. Returns them lowercased.
function connectionTokensFromValues(string[] connectionValues) returns string[] {
    string[] tokens = [];
    foreach string connectionValue in connectionValues {
        string[] parts = splitByComma(text = connectionValue);
        foreach string part in parts {
            string trimmedToken = part.trim().toLowerAscii();
            if trimmedToken != "" {
                tokens.push(trimmedToken);
            }
        }
    }
    return tokens;
}

function splitByComma(string text) returns string[] {
    string[] parts = [];
    int startIndex = 0;
    while true {
        int? separatorIndex = text.indexOf(",", startIndex);
        if separatorIndex is () {
            parts.push(text.substring(startIndex));
            break;
        }
        int separatorPosition = separatorIndex;
        parts.push(text.substring(startIndex, separatorPosition));
        startIndex = separatorPosition + 1;
    }
    return parts;
}

// Forwards the inbound request to a backend origin over a raw TCP socket.
// Building the HTTP/1.1 request bytes by hand lets us omit the Connection
// header entirely — the high-level http:Client always injects one, which the
// benchmark rejects as a forwarded hop-by-hop header.
function forwardOverTcp(string backendHost, int backendPort, http:Request inboundRequest,
        byte[] requestBody) returns BackendResponse|error {

    byte[] requestBytes = buildRequestBytes(
        backendHost = backendHost,
        backendPort = backendPort,
        inboundRequest = inboundRequest,
        requestBody = requestBody
    );

    tcp:Client socketClient = check new (backendHost, backendPort, timeout = 30);
    check socketClient->writeBytes(requestBytes);

    byte[] responseBuffer = [];
    ParsedHead? parsedHead = ();
    int bodyStart = -1;

    while true {
        byte[]|tcp:Error chunkResult = socketClient->readBytes();
        if chunkResult is tcp:Error {
            break;
        }
        foreach byte singleByte in chunkResult {
            responseBuffer.push(singleByte);
        }

        if parsedHead is () {
            int boundaryIndex = indexOfPattern(data = responseBuffer, pattern = [13, 10, 13, 10], fromIndex = 0);
            if boundaryIndex >= 0 {
                bodyStart = boundaryIndex + 4;
                parsedHead = check parseHead(buffer = responseBuffer, headBoundary = boundaryIndex);
            }
        }

        ParsedHead? currentHead = parsedHead;
        if currentHead is ParsedHead {
            if currentHead.chunked {
                int terminatorIndex = indexOfPattern(data = responseBuffer, pattern = [48, 13, 10, 13, 10], fromIndex = bodyStart);
                if terminatorIndex >= 0 {
                    break;
                }
            } else if currentHead.contentLength >= 0 {
                if responseBuffer.length() >= bodyStart + currentHead.contentLength {
                    break;
                }
            } else if isBodylessStatus(statusCode = currentHead.statusCode) {
                break;
            }
        }
    }

    error? closeResult = socketClient->close();
    if closeResult is error {
        // Ignore close failures; the response has already been read.
    }

    ParsedHead? finalHead = parsedHead;
    if finalHead is () {
        return error("no response head received from backend");
    }

    byte[] responseBody;
    if finalHead.chunked {
        responseBody = check dechunk(buffer = responseBuffer, startIndex = bodyStart);
    } else if finalHead.contentLength >= 0 {
        int available = responseBuffer.length();
        int bodyEnd = bodyStart + finalHead.contentLength;
        int clampedEnd = bodyEnd <= available ? bodyEnd : available;
        responseBody = responseBuffer.slice(bodyStart, clampedEnd);
    } else {
        int available = responseBuffer.length();
        responseBody = bodyStart <= available ? responseBuffer.slice(bodyStart, available) : [];
    }

    return {statusCode: finalHead.statusCode, headers: finalHead.headers, body: responseBody};
}

// Serializes the request line, headers and body. Preserves method, path+query,
// end-to-end headers and the raw body. Drops hop-by-hop headers, the inbound
// Host and the inbound Content-Length; sets the correct Host and Content-Length
// for this hop and emits no Connection header.
function buildRequestBytes(string backendHost, int backendPort, http:Request inboundRequest,
        byte[] requestBody) returns byte[] {

    string authority = backendHost + ":" + backendPort.toString();
    string requestText = inboundRequest.method + " " + inboundRequest.rawPath + " HTTP/1.1\r\n";
    requestText = requestText + "Host: " + authority + "\r\n";

    string[] connectionTokens = [];
    string[]|error connectionValues = inboundRequest.getHeaders("connection");
    if connectionValues is string[] {
        connectionTokens = connectionTokensFromValues(connectionValues = connectionValues);
    }

    string[] headerNames = inboundRequest.getHeaderNames();
    foreach string headerName in headerNames {
        string loweredName = headerName.toLowerAscii();
        if isHopByHopHeader(loweredName = loweredName) || loweredName == "host" || loweredName == "content-length"
                || connectionTokens.indexOf(loweredName) != () {
            continue;
        }
        string[]|error headerValues = inboundRequest.getHeaders(headerName);
        if headerValues is error {
            continue;
        }
        foreach string headerValue in headerValues {
            requestText = requestText + headerName + ": " + headerValue + "\r\n";
        }
    }

    requestText = requestText + "Content-Length: " + requestBody.length().toString() + "\r\n\r\n";

    byte[] requestBytes = requestText.toBytes();
    foreach byte singleByte in requestBody {
        requestBytes.push(singleByte);
    }
    return requestBytes;
}

function parseHead(byte[] buffer, int headBoundary) returns ParsedHead|error {
    byte[] headSlice = buffer.slice(0, headBoundary);
    string headText = check string:fromBytes(headSlice);
    string[] lines = splitLines(text = headText);
    if lines.length() == 0 {
        return error("empty response head");
    }

    int statusCode = check parseStatusCode(statusLine = lines[0]);
    HttpHeader[] headers = [];
    int contentLength = -1;
    boolean chunked = false;

    int index = 1;
    while index < lines.length() {
        string line = lines[index];
        index += 1;
        if line.trim() == "" {
            continue;
        }
        int? colonIndex = line.indexOf(":");
        if colonIndex is () {
            continue;
        }
        int colonPosition = colonIndex;
        string headerName = line.substring(0, colonPosition).trim();
        string headerValue = line.substring(colonPosition + 1).trim();
        headers.push({name: headerName, value: headerValue});

        string loweredName = headerName.toLowerAscii();
        if loweredName == "content-length" {
            int|error parsedLength = int:fromString(headerValue);
            if parsedLength is int {
                contentLength = parsedLength;
            }
        } else if loweredName == "transfer-encoding" {
            if headerValue.toLowerAscii().includes("chunked") {
                chunked = true;
            }
        }
    }

    return {statusCode, headers, contentLength, chunked};
}

function parseStatusCode(string statusLine) returns int|error {
    int? firstSpace = statusLine.indexOf(" ");
    if firstSpace is () {
        return error("malformed status line");
    }
    string afterVersion = statusLine.substring(firstSpace + 1);
    int? secondSpace = afterVersion.indexOf(" ");
    string codeText = secondSpace is int ? afterVersion.substring(0, secondSpace) : afterVersion;
    int statusCode = check int:fromString(codeText.trim());
    return statusCode;
}

function splitLines(string text) returns string[] {
    string[] lines = [];
    int startIndex = 0;
    while true {
        int? separatorIndex = text.indexOf("\r\n", startIndex);
        if separatorIndex is () {
            lines.push(text.substring(startIndex));
            break;
        }
        int separatorPosition = separatorIndex;
        lines.push(text.substring(startIndex, separatorPosition));
        startIndex = separatorPosition + 2;
    }
    return lines;
}

function isBodylessStatus(int statusCode) returns boolean {
    return statusCode == 204 || statusCode == 304 || (statusCode >= 100 && statusCode < 200);
}

function dechunk(byte[] buffer, int startIndex) returns byte[]|error {
    byte[] decoded = [];
    int position = startIndex;
    int totalLength = buffer.length();

    while position < totalLength {
        int lineEnd = indexOfPattern(data = buffer, pattern = [13, 10], fromIndex = position);
        if lineEnd < 0 {
            break;
        }
        byte[] sizeBytes = buffer.slice(position, lineEnd);
        string sizeLine = check string:fromBytes(sizeBytes);
        int? extensionIndex = sizeLine.indexOf(";");
        string sizeText = extensionIndex is int ? sizeLine.substring(0, extensionIndex) : sizeLine;
        int chunkSize = check parseHexInt(hexText = sizeText.trim());
        position = lineEnd + 2;
        if chunkSize == 0 {
            break;
        }
        int chunkEnd = position + chunkSize;
        if chunkEnd > totalLength {
            chunkEnd = totalLength;
        }
        byte[] chunkData = buffer.slice(position, chunkEnd);
        foreach byte singleByte in chunkData {
            decoded.push(singleByte);
        }
        position = chunkEnd + 2;
    }
    return decoded;
}

function parseHexInt(string hexText) returns int|error {
    string loweredHex = hexText.toLowerAscii();
    int hexLength = loweredHex.length();
    if hexLength == 0 {
        return error("empty hex value");
    }
    string hexDigits = "0123456789abcdef";
    int result = 0;
    int index = 0;
    while index < hexLength {
        string singleChar = loweredHex.substring(index, index + 1);
        int? digitValue = hexDigits.indexOf(singleChar);
        if digitValue is () {
            return error("invalid hex digit");
        }
        int digit = digitValue;
        result = result * 16 + digit;
        index += 1;
    }
    return result;
}

function indexOfPattern(byte[] data, byte[] pattern, int fromIndex) returns int {
    int dataLength = data.length();
    int patternLength = pattern.length();
    if patternLength == 0 {
        return fromIndex;
    }
    int lastStart = dataLength - patternLength;
    int startPosition = fromIndex >= 0 ? fromIndex : 0;
    int i = startPosition;
    while i <= lastStart {
        boolean matched = true;
        int j = 0;
        while j < patternLength {
            if data[i + j] != pattern[j] {
                matched = false;
                break;
            }
            j += 1;
        }
        if matched {
            return i;
        }
        i += 1;
    }
    return -1;
}
