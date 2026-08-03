import ballerina/http;
import ballerina/log;
import ballerinax/rabbitmq;

// ---------------------------------------------------------------------------
// HTTP readiness endpoint
// ---------------------------------------------------------------------------

// Exposes GET /health on the fixed readiness port. The RabbitMQ consumer is
// attached to a module-level `listener`, so by the time the HTTP listener is
// accepting connections the consumer has already been started by the runtime.
service /health on new http:Listener(63856) {
    resource function get .() returns http:Ok {
        return {body: "READY"};
    }
}

// ---------------------------------------------------------------------------
// Message model
// ---------------------------------------------------------------------------

// `amount` is typed as `decimal` so both integral and fractional JSON numbers
// bind successfully, while non-numeric or missing values fail conversion and
// are rejected. Records are open so unrelated extra fields do not break binding.
type Payload record {
    decimal amount;
};

type Message record {
    string messageId?;
    Payload payload;
};

// ---------------------------------------------------------------------------
// RabbitMQ consumer (Dead Letter Channel pattern)
// ---------------------------------------------------------------------------

// Connect to the broker owned by the benchmark. Credentials and the default
// virtual host match amqp://guest:guest@127.0.0.1:63857/.
listener rabbitmq:Listener messageListener = new (
    "127.0.0.1",
    63857,
    username = "guest",
    password = "guest"
);

// Manual acknowledgements (`autoAck: false`) so every delivery is explicitly
// acked or rejected. The source `messages` queue is declared with a dead letter
// exchange, so a nack with requeue disabled routes the message to that exchange
// (and on to `dead-letters` with the `x-death` metadata) rather than us
// publishing there directly.
// The Ballerina listener re-declares the subscribed queue on attach. RabbitMQ
// rejects a re-declaration whose arguments differ from the existing queue, so
// the config below mirrors the broker's existing durable `messages` queue
// (its dead letter exchange and routing key) to keep the declaration equivalent.
// We never publish to `dead-letters` ourselves — the broker's DLX handles it.
@rabbitmq:ServiceConfig {
    queueName: "messages",
    autoAck: false,
    config: {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: {
            "x-dead-letter-exchange": "token-bench.dead-letters",
            "x-dead-letter-routing-key": "dead-letters"
        }
    }
}
service rabbitmq:Service on messageListener {

    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) {
        Message|error parsed = parseMessage(message.content);

        if parsed is error {
            // Malformed JSON, missing payload, or a non-numeric amount.
            log:printWarn("Rejecting malformed/invalid message", 'error = parsed);
            reject(caller);
            return;
        }

        if parsed.payload.amount >= 0d {
            rabbitmq:Error? ackResult = caller->basicAck();
            if ackResult is rabbitmq:Error {
                log:printError("Failed to acknowledge message", 'error = ackResult);
            }
        } else {
            // Negative amount: dead-letter it via the broker's DLX.
            log:printInfo("Dead-lettering message with negative amount",
                    messageId = parsed.messageId ?: "unknown");
            reject(caller);
        }
    }
}

// Rejects a delivery with requeue disabled, so RabbitMQ routes it through the
// configured dead letter exchange.
isolated function reject(rabbitmq:Caller caller) {
    rabbitmq:Error? nackResult = caller->basicNack(false, false);
    if nackResult is rabbitmq:Error {
        log:printError("Failed to negatively acknowledge message", 'error = nackResult);
    }
}

// Parses the raw message bytes into a typed `Message`. Any failure (invalid
// UTF-8, invalid JSON, missing/non-numeric `payload.amount`) surfaces as an error.
isolated function parseMessage(byte[] content) returns Message|error {
    string text = check string:fromBytes(content);
    Message message = check text.fromJsonStringWithType();
    return message;
}
