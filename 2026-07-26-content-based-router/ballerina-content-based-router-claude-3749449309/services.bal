import ballerina/http;

service / on new http:Listener(routerPort) {

    // Readiness probe.
    isolated resource function get health() returns http:Ok {
        return http:OK;
    }

    // Content-Based Router. The body is validated against the input schema
    // before any backend is contacted; invalid JSON or a body that does not
    // satisfy the schema yields a 400. Valid requests are forwarded (over raw
    // HTTP/1.1) to the backend selected by `messageType`, preserving method,
    // path, query, raw body and end-to-end headers. The backend response is
    // relayed with its status and body exactly and only end-to-end headers.
    isolated resource function post messages(http:Request req)
            returns http:Response|http:BadRequest|error {

        byte[]|error rawBody = req.getBinaryPayload();
        if rawBody is error {
            return <http:BadRequest>{};
        }

        string? messageType = classify(rawBody);
        if messageType is () {
            return <http:BadRequest>{};
        }

        [string, int] origin = messageType == "order" ? ordersOrigin : invoicesOrigin;
        return forwardRequest(origin[0], origin[1], req, rawBody);
    }
}
