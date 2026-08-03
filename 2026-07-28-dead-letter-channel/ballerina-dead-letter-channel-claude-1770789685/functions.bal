// Extracts the numeric `payload.amount` from a raw message body.
//
// Returns the amount as a decimal when the JSON is well-formed and
// `payload.amount` is a number. Returns an error for malformed JSON or when
// `payload.amount` is missing or non-numeric, so the caller can dead-letter it.
isolated function extractAmount(byte[] content) returns decimal|error {
    string text = check string:fromBytes(content);
    json parsed = check text.fromJsonString();
    json amount = check parsed.payload.amount;
    if amount is int|decimal {
        return <decimal>amount;
    }
    return error("payload.amount is not numeric");
}
