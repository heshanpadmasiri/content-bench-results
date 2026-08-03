import ballerina/http;
import ballerina/sql;

service / on new http:Listener(servicePort) {

    isolated resource function get health() returns http:Ok {
        return {body: {status: "UP"}};
    }

    isolated resource function post messages(IncomingMessage message)
            returns http:Response|http:BadRequest|http:NotFound|http:ServiceUnavailable
                |http:Accepted|http:BadGateway|error {

        // Reject an empty/blank user id.
        if message.user.id.trim().length() == 0 {
            return <http:BadRequest>{body: {message: "user.id must be a non-empty string"}};
        }

        // Reject a request that already carries an address at the top level or under user.
        if message.hasKey("address") || message.user.hasKey("address") {
            return <http:BadRequest>{body: {message: "request must not contain an address field"}};
        }

        // Look up the address. Missing row -> 404; any other DB failure -> 503.
        AddressRow|sql:Error row = lookupAddress(message.user.id);
        if row is sql:NoRowsError {
            return <http:NotFound>{body: {message: "no address found for user"}};
        }
        if row is sql:Error {
            return <http:ServiceUnavailable>{body: {message: "database lookup failed"}};
        }

        // Enrich: preserve every original field, add the top-level `address`.
        map<json> enriched = check message.cloneWithType();
        enriched["address"] = row.toJson();

        // Forward to the downstream endpoint.
        http:Response|http:ClientError resp = downstreamClient->post("/enriched-messages", enriched);
        if resp is http:ClientError {
            return <http:BadGateway>{body: {message: "downstream endpoint unreachable"}};
        }

        int status = resp.statusCode;
        if status >= 200 && status < 300 {
            return <http:Accepted>{};
        }

        // Relay the downstream status and body verbatim.
        http:Response out = new;
        out.statusCode = status;
        byte[]|http:ClientError body = resp.getBinaryPayload();
        if body is byte[] {
            out.setBinaryPayload(body);
        }
        string contentType = resp.getContentType();
        if contentType.length() > 0 {
            error? setResult = out.setContentType(contentType);
            if setResult is error {
                // Content type could not be applied; the body is still relayed.
            }
        }
        return out;
    }
}
