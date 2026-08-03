import ballerina/http;
import ballerina/tcp;

// Backend origins for content-based routing.
const string ORDERS_HOST = "127.0.0.1";
const int ORDERS_PORT = 57811;
const string INVOICES_HOST = "127.0.0.1";
const int INVOICES_PORT = 57812;

const byte CR = 13;
const byte LF = 10;

// Standard hop-by-hop headers plus Host and Content-Length must not be relayed.
// Content-Length and Transfer-Encoding are framing headers regenerated per hop.
final readonly & string[] SKIP_HEADERS = [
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

service / on new http:Listener(57810) {

    // Readiness probe.
    resource function get health() returns http:Ok {
        return {body: {status: "UP"}};
    }

    // Content-Based Router.
    resource function post messages(http:Request req) returns http:Response|error {
        // Read the raw body so it can be validated and relayed byte-for-byte.
        byte[]|error rawBody = req.getBinaryPayload();
        if rawBody is error {
            return badRequest();
        }

        // Validate against the input schema without contacting a backend.
        string|error bodyStr = string:fromBytes(rawBody);
        if bodyStr is error {
            return badRequest();
        }
        json|error parsed = bodyStr.fromJsonString();
        if parsed !is map<json> {
            return badRequest();
        }
        json messageType = parsed["messageType"];
        if messageType !is string {
            return badRequest();
        }

        string host;
        int port;
        if messageType == "order" {
            host = ORDERS_HOST;
            port = ORDERS_PORT;
        } else if messageType == "invoice" {
            host = INVOICES_HOST;
            port = INVOICES_PORT;
        } else {
            return badRequest();
        }

        // Collect end-to-end request headers, dropping hop-by-hop headers, Host,
        // Content-Length and any header enumerated in the incoming Connection header.
        string[] reqSkip = skipSet(req.getHeaders("connection"));
        string[][] fwdHeaders = [];
        foreach string headerName in req.getHeaderNames() {
            if reqSkip.indexOf(headerName.toLowerAscii()) is int {
                continue;
            }
            string[]|error values = req.getHeaders(headerName);
            if values is error {
                continue;
            }
            foreach string value in values {
                fwdHeaders.push([headerName, value]);
            }
        }

        // Forward over a raw socket so no Connection header is sent to the backend.
        [int, string[][], byte[]] result = check forwardRaw(host, port, req.method, req.rawPath, fwdHeaders, rawBody);
        return buildResponse(result[0], result[1], result[2]);
    }
}

// Combines the static skip list with any tokens enumerated in a Connection header.
function skipSet(string[]|error connectionHeaders) returns string[] {
    string[] skip = [...SKIP_HEADERS];
    if connectionHeaders is string[] {
        foreach string header in connectionHeaders {
            foreach string token in re `,`.split(header) {
                skip.push(token.trim().toLowerAscii());
            }
        }
    }
    return skip;
}

// Builds the client-facing response, relaying the backend status, body and
// end-to-end headers only.
function buildResponse(int status, string[][] respHeaders, byte[] body) returns http:Response {
    string[] connectionValues = [];
    foreach string[] pair in respHeaders {
        if pair[0].toLowerAscii() == "connection" {
            connectionValues.push(pair[1]);
        }
    }
    string[] respSkip = skipSet(connectionValues);

    http:Response resp = new;
    resp.statusCode = status;
    resp.setBinaryPayload(body);
    // setBinaryPayload defaults the content type; the loop restores the real one.
    boolean contentTypeSet = false;
    foreach string[] pair in respHeaders {
        string name = pair[0];
        if respSkip.indexOf(name.toLowerAscii()) is int {
            continue;
        }
        if name.toLowerAscii() == "content-type" && !contentTypeSet {
            resp.setHeader(name, pair[1]);
            contentTypeSet = true;
        } else {
            resp.addHeader(name, pair[1]);
        }
    }
    return resp;
}

// Minimal HTTP/1.1 client over a raw TCP socket. Sends no Connection header so
// no hop-by-hop connection metadata reaches the backend. Returns the status
// code, the response headers in order, and the raw response body.
function forwardRaw(string host, int port, string method, string path, string[][] headers, byte[] body)
        returns [int, string[][], byte[]]|error {
    tcp:Client socket = check new (host, port, timeout = 30);
    string requestHead = method + " " + path + " HTTP/1.1\r\n";
    requestHead += "Host: " + host + ":" + port.toString() + "\r\n";
    foreach string[] pair in headers {
        requestHead += pair[0] + ": " + pair[1] + "\r\n";
    }
    requestHead += "Content-Length: " + body.length().toString() + "\r\n\r\n";
    byte[] outBytes = [...requestHead.toBytes(), ...body];
    check socket->writeBytes(outBytes);

    // Read until the end of the header block (CRLF CRLF).
    byte[] buf = [];
    int headerEnd = indexOfHeaderEnd(buf);
    while headerEnd < 0 {
        byte[] chunk = check socket->readBytes();
        if chunk.length() == 0 {
            break;
        }
        buf.push(...chunk);
        headerEnd = indexOfHeaderEnd(buf);
    }
    if headerEnd < 0 {
        check socket->close();
        return error("malformed backend response");
    }

    string headerBlock = check string:fromBytes(buf.slice(0, headerEnd));
    int bodyStart = headerEnd + 4;
    string[] lines = re `\r\n`.split(headerBlock);

    string[] statusParts = re ` `.split(lines[0]);
    if statusParts.length() < 2 {
        check socket->close();
        return error("malformed status line");
    }
    int status = check int:fromString(statusParts[1]);

    string[][] respHeaders = [];
    int contentLength = -1;
    boolean chunked = false;
    int idx = 1;
    while idx < lines.length() {
        string line = lines[idx];
        int? colon = line.indexOf(":");
        if colon is int {
            string name = line.substring(0, colon).trim();
            string value = line.substring(colon + 1).trim();
            respHeaders.push([name, value]);
            string lname = name.toLowerAscii();
            if lname == "content-length" {
                int|error parsedLen = int:fromString(value);
                if parsedLen is int {
                    contentLength = parsedLen;
                }
            } else if lname == "transfer-encoding" && value.toLowerAscii().includes("chunked") {
                chunked = true;
            }
        }
        idx += 1;
    }

    byte[] bodyBytes = buf.slice(bodyStart);
    if chunked {
        while !endsWithZeroChunk(bodyBytes) {
            byte[]|error chunk = socket->readBytes();
            if chunk is error || chunk.length() == 0 {
                break;
            }
            bodyBytes.push(...chunk);
        }
        bodyBytes = dechunk(bodyBytes);
    } else if contentLength >= 0 {
        while bodyBytes.length() < contentLength {
            byte[]|error chunk = socket->readBytes();
            if chunk is error || chunk.length() == 0 {
                break;
            }
            bodyBytes.push(...chunk);
        }
        if bodyBytes.length() > contentLength {
            bodyBytes = bodyBytes.slice(0, contentLength);
        }
    } else {
        // No framing headers: read until the peer closes the connection.
        while true {
            byte[]|error chunk = socket->readBytes();
            if chunk is error || chunk.length() == 0 {
                break;
            }
            bodyBytes.push(...chunk);
        }
    }

    check socket->close();
    return [status, respHeaders, bodyBytes];
}

function indexOfHeaderEnd(byte[] buf) returns int {
    int i = 0;
    while i + 3 < buf.length() {
        if buf[i] == CR && buf[i + 1] == LF && buf[i + 2] == CR && buf[i + 3] == LF {
            return i;
        }
        i += 1;
    }
    return -1;
}

function endsWithZeroChunk(byte[] b) returns boolean {
    int n = b.length();
    if n < 5 {
        return false;
    }
    return b[n - 5] == 48 && b[n - 4] == CR && b[n - 3] == LF && b[n - 2] == CR && b[n - 1] == LF;
}

function dechunk(byte[] b) returns byte[] {
    byte[] out = [];
    int i = 0;
    while i < b.length() {
        int lineEnd = i;
        while lineEnd + 1 < b.length() && !(b[lineEnd] == CR && b[lineEnd + 1] == LF) {
            lineEnd += 1;
        }
        string sizeHex = "";
        string|error parsedLine = string:fromBytes(b.slice(i, lineEnd));
        if parsedLine is string {
            sizeHex = parsedLine.trim();
        }
        int|error size = parseHex(sizeHex);
        if size !is int || size == 0 {
            break;
        }
        int dataStart = lineEnd + 2;
        int dataEnd = dataStart + size;
        if dataEnd > b.length() {
            dataEnd = b.length();
        }
        out.push(...b.slice(dataStart, dataEnd));
        i = dataEnd + 2;
    }
    return out;
}

function parseHex(string h) returns int|error {
    if h.length() == 0 {
        return error("empty hex");
    }
    int result = 0;
    foreach string:Char c in h {
        int digit;
        if c >= "0" && c <= "9" {
            digit = c.toCodePointInt() - 48;
        } else if c >= "a" && c <= "f" {
            digit = c.toCodePointInt() - 87;
        } else if c >= "A" && c <= "F" {
            digit = c.toCodePointInt() - 55;
        } else {
            return error("bad hex");
        }
        result = result * 16 + digit;
    }
    return result;
}

function badRequest() returns http:Response {
    http:Response resp = new;
    resp.statusCode = http:STATUS_BAD_REQUEST;
    return resp;
}
