import ballerina/http;

service / on new http:Listener(routerPort) {

    // Readiness probe.
    isolated resource function get health() returns http:Ok {
        return {body: {status: "ok"}};
    }

    // Content-based router. Validates the payload against the input schema and
    // relays the request to the backend selected by `messageType`, then relays
    // the backend response back to the caller unchanged.
    isolated resource function post messages(http:Request req) returns http:Response|http:BadRequest|error {
        byte[]|error body = req.getBinaryPayload();
        if body is error {
            return <http:BadRequest>{body: {message: "invalid request body"}};
        }

        string? target = routeFor(body);
        if target is () {
            // Invalid JSON or schema violation: never contact a backend.
            return <http:BadRequest>{body: {message: "request does not satisfy the required schema"}};
        }

        [string, int] backend = target == "order" ? [ordersHost, ordersPort] : [invoicesHost, invoicesPort];
        http:Response response = check forward(req, backend[0], backend[1], body);
        return response;
    }
}
