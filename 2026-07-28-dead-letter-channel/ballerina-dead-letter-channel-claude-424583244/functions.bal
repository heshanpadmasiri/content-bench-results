import ballerina/lang.value;

// Decides whether a raw message body should be acknowledged.
//
// Returns `true` (ack) only when the body is valid JSON with a numeric
// `payload.amount` that is zero or positive. Returns `false` (reject) for
// negative amounts, missing/non-numeric amounts, and malformed messages.
isolated function isAcceptable(byte[] content) returns boolean {
    string|error text = string:fromBytes(content);
    if text !is string {
        return false;
    }

    json|error parsed = value:fromJsonString(text);
    if parsed !is map<json> {
        return false;
    }

    json payload = parsed["payload"];
    if payload !is map<json> {
        return false;
    }

    json amount = payload["amount"];
    if amount is int {
        return amount >= 0;
    }
    if amount is float {
        return amount >= 0.0;
    }
    if amount is decimal {
        return amount >= 0d;
    }
    // Missing or non-numeric amount (including boolean/string/null) is rejected.
    return false;
}
