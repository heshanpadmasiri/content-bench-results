import ballerina/http;
import ballerina/log;
import ballerinax/rabbitmq;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------
// RabbitMQ broker: amqp://guest:guest@127.0.0.1:49690/
configurable string amqpHost = "127.0.0.1";
configurable int amqpPort = 49690;
configurable string amqpUser = "guest";
configurable string amqpPassword = "guest";
configurable string amqpVirtualHost = "/";

// Source queue that is already declared (with a dead letter exchange) by the
// benchmark. We must NOT redeclare it, so no `config` is supplied below.
const string SOURCE_QUEUE = "messages";

// Readiness HTTP port.
const int HEALTH_PORT = 49689;

// ---------------------------------------------------------------------------
// RabbitMQ consumer (Dead Letter Channel pattern)
// ---------------------------------------------------------------------------
listener rabbitmq:Listener messageListener = new (amqpHost, amqpPort,
    username = amqpUser,
    password = amqpPassword,
    virtualHost = amqpVirtualHost
);

// The expected message shape.
type PayloadMessage record {
    string messageId?;
    record {
        decimal amount;
    } payload;
};

@rabbitmq:ServiceConfig {
    queueName: SOURCE_QUEUE,
    // The queue already exists with a dead letter exchange. The listener always
    // (re)declares the queue, so we must pass arguments that exactly match the
    // pre-declared queue; otherwise RabbitMQ returns PRECONDITION_FAILED.
    // Matching args make the declare idempotent (equivalent to a passive check).
    config: {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: {
            "x-dead-letter-exchange": "token-bench.dead-letters",
            "x-dead-letter-routing-key": "dead-letters"
        }
    },
    // Manual acknowledgements: we ack/nack every delivery ourselves.
    autoAck: false
}
service rabbitmq:Service on messageListener {

    isolated remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) {
        boolean accept = shouldAccept(message.content);
        if accept {
            rabbitmq:Error? ackResult = caller->basicAck();
            if ackResult is rabbitmq:Error {
                log:printError("failed to ack message", ackResult);
            }
        } else {
            // Reject with requeue disabled so RabbitMQ routes the message
            // through the configured dead letter exchange (adding x-death).
            rabbitmq:Error? nackResult = caller->basicNack(multiple = false, requeue = false);
            if nackResult is rabbitmq:Error {
                log:printError("failed to nack message", nackResult);
            }
        }
    }
}

// Decide whether a raw message body should be acknowledged.
// Accept when payload.amount is a valid number >= 0; reject otherwise
// (negative amount, missing/non-numeric amount, or malformed JSON).
isolated function shouldAccept(byte[] content) returns boolean {
    string|error text = string:fromBytes(content);
    if text is error {
        log:printError("malformed message: not valid UTF-8", text);
        return false;
    }
    json|error parsed = text.fromJsonString();
    if parsed is error {
        log:printError("malformed message: invalid JSON", parsed, body = text);
        return false;
    }
    PayloadMessage|error typed = parsed.cloneWithType(PayloadMessage);
    if typed is error {
        log:printError("malformed message: missing numeric payload.amount", typed, body = text);
        return false;
    }
    return typed.payload.amount >= 0d;
}

// ---------------------------------------------------------------------------
// Readiness HTTP server
// ---------------------------------------------------------------------------
service /health on new http:Listener(HEALTH_PORT) {
    resource function get .() returns http:Ok {
        return {body: {status: "UP"}};
    }
}
