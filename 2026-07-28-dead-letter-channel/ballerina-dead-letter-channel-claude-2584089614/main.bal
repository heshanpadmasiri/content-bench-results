import ballerina/http;
import ballerina/log;
import ballerinax/rabbitmq;

// ---- Configuration ---------------------------------------------------------

const string RABBITMQ_HOST = "127.0.0.1";
const int RABBITMQ_PORT = 50233;
const string SOURCE_QUEUE = "messages";

const int HEALTH_PORT = 50232;

// The source queue `messages` is pre-declared by the benchmark as a durable
// queue configured with a dead letter exchange. The `rabbitmq:Listener`
// re-declares its subscribed queue on startup, so these arguments MUST match
// the existing declaration exactly, otherwise RabbitMQ rejects it with
// PRECONDITION_FAILED. They were confirmed against the live broker.
const string DLX_NAME = "token-bench.dead-letters";
const string DLX_ROUTING_KEY = "dead-letters";

// ---- Message model ---------------------------------------------------------

// Open records: extra fields are ignored, but `payload.amount` must be present
// and be a JSON number, otherwise conversion fails and the message is treated
// as malformed and rejected.
type Payload record {
    decimal amount;
};

type Message record {
    string messageId;
    Payload payload;
};

// ---- HTTP readiness endpoint ----------------------------------------------

// GET /health on port 50232 returns 200 once the service is up.
service /health on new http:Listener(HEALTH_PORT) {
    resource function get .() returns http:Ok {
        return {body: "OK"};
    }
}

// ---- RabbitMQ consumer (Dead Letter Channel) -------------------------------

// Push-based subscription: this registers an active consumer on `messages`
// (via basicConsume) and keeps consuming for the lifetime of the application.
// Credentials default to guest/guest, matching the benchmark broker URL
// amqp://guest:guest@127.0.0.1:50233/.
listener rabbitmq:Listener messageListener = new (RABBITMQ_HOST, RABBITMQ_PORT);

// Manual acknowledgements (autoAck = false). The `config` mirrors the queue's
// existing declaration so the listener's declare is an idempotent no-op rather
// than a conflicting redeclaration. A plain basicNack with requeue = false then
// lets RabbitMQ route rejected messages through the configured dead letter
// exchange (adding the x-death metadata the benchmark checks for).
@rabbitmq:ServiceConfig {
    queueName: SOURCE_QUEUE,
    autoAck: false,
    config: {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: {
            "x-dead-letter-exchange": DLX_NAME,
            "x-dead-letter-routing-key": DLX_ROUTING_KEY
        }
    }
}
service rabbitmq:Service on messageListener {
    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        if isAcceptable(message.content) {
            // Zero or positive amount -> acknowledge.
            check caller->basicAck();
        } else {
            // Negative amount, malformed, or missing/non-numeric amount ->
            // reject with requeue disabled so RabbitMQ dead-letters it via DLX.
            check caller->basicNack(false, false);
        }
    }
}

// Returns true when the message should be acknowledged (payload.amount >= 0),
// false when it must be rejected (negative amount, malformed, or missing/
// non-numeric amount).
isolated function isAcceptable(byte[] content) returns boolean {
    do {
        string text = check string:fromBytes(content);
        json j = check text.fromJsonString();
        Message msg = check j.cloneWithType();
        return msg.payload.amount >= 0d;
    } on fail error e {
        log:printError("rejecting unprocessable message", 'error = e);
        return false;
    }
}
