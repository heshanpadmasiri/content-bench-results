import ballerina/http;
import ballerina/log;
import ballerinax/rabbitmq;

// Health check response for readiness probes.
type HealthResponse record {|
    string status;
|};

// Readiness endpoint. Returns a 2xx response once the service is up.
service /health on new http:Listener(52019) {
    isolated resource function get .() returns HealthResponse {
        return {status: "UP"};
    }
}

// RabbitMQ listener connected to the broker owned by the benchmark.
listener rabbitmq:Listener messageListener = new (
    host = "127.0.0.1",
    port = 52020,
    connectionData = {
        username: "guest",
        password: "guest",
        virtualHost: "/"
    }
);

// Consumer for the `messages` queue implementing the Dead Letter Channel pattern.
// Manual acknowledgements are used (autoAck disabled) so that negative
// deliveries can be rejected with requeue disabled, letting RabbitMQ route them
// through the configured dead letter exchange.
// The queue is declared with matching arguments so the declaration is
// equivalent to the pre-existing durable queue (RabbitMQ requires equivalent
// arguments; it does not redeclare the queue with different settings).
@rabbitmq:ServiceConfig {
    queueName: "messages",
    autoAck: false,
    config: {
        durable: true,
        arguments: {
            "x-dead-letter-exchange": "token-bench.dead-letters",
            "x-dead-letter-routing-key": "dead-letters"
        }
    }
}
service rabbitmq:Service on messageListener {
    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        boolean accept = shouldAccept(message.content);
        if accept {
            check caller->basicAck();
        } else {
            // Reject with requeue disabled so RabbitMQ dead-letters the message
            // via the configured dead letter exchange (recording x-death metadata).
            check caller->basicNack(multiple = false, requeue = false);
        }
    }
}

// Returns true when the message should be acknowledged, false when it should be
// dead-lettered. A message is accepted only when it is well-formed JSON with a
// numeric `payload.amount` that is zero or positive.
isolated function shouldAccept(byte[] content) returns boolean {
    string|error text = string:fromBytes(content);
    if text is error {
        log:printWarn("failed to decode message body", 'error = text);
        return false;
    }
    json|error parsed = text.fromJsonString();
    if parsed is error {
        log:printWarn("malformed JSON message", body = text);
        return false;
    }
    json|error amount = parsed.payload.amount;
    if amount is error {
        log:printWarn("missing payload.amount", body = text);
        return false;
    }
    if amount is int|float|decimal {
        decimal|error value = amount.cloneWithType(decimal);
        if value is error {
            return false;
        }
        return value >= 0d;
    }
    // Non-numeric amount (string, boolean, null, object, array).
    log:printWarn("non-numeric payload.amount", body = text);
    return false;
}
