import ballerina/http;
import ballerina/log;
import ballerinax/rabbitmq;

// RabbitMQ broker coordinates (owned by the benchmark).
const string RABBITMQ_HOST = "127.0.0.1";
const int RABBITMQ_PORT = 64040;
const string SOURCE_QUEUE = "messages";

// HTTP readiness port.
const int HEALTH_PORT = 64039;

// Readiness endpoint. Returns 200 OK once the service is up.
service /health on new http:Listener(HEALTH_PORT) {
    resource function get .() returns http:Ok {
        return {body: "OK"};
    }
}

// RabbitMQ listener. guest/guest are the default RabbitMQ credentials, so the
// host/port pair is sufficient.
listener rabbitmq:Listener sourceListener = new (RABBITMQ_HOST, RABBITMQ_PORT);

// Consumer for the source queue. This attaches a real `basic.consume`
// subscription so the queue shows an active consumer.
//
// The listener always issues an active `queueDeclare` when it attaches. To
// avoid a PRECONDITION_FAILED clash with the pre-declared durable `messages`
// queue, `config` mirrors that queue's exact properties and dead letter
// arguments, making the declare an equivalent (idempotent) no-op. These values
// were read from the broker and must not diverge from the live queue.
//
// autoAck = false enables manual acknowledgements so each delivery is acked or
// rejected explicitly.
@rabbitmq:ServiceConfig {
    queueName: SOURCE_QUEUE,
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
service on sourceListener {
    remote function onMessage(rabbitmq:AnydataMessage message, rabbitmq:Caller caller) {
        decimal|error amount = extractAmount(message.content);

        if amount is error {
            // Malformed message or missing/non-numeric amount: reject without
            // requeue so RabbitMQ routes it through the dead letter exchange.
            log:printError("rejecting malformed message", amount);
            reject(caller);
            return;
        }

        if amount >= 0d {
            // Zero or positive: acknowledge.
            rabbitmq:Error? ackResult = caller->basicAck();
            if ackResult is rabbitmq:Error {
                log:printError("failed to ack message", ackResult);
            }
        } else {
            // Negative: reject without requeue -> dead letter exchange.
            reject(caller);
        }
    }
}

// Negatively acknowledges a delivery with requeue disabled so that RabbitMQ
// routes it through the queue's configured dead letter exchange.
isolated function reject(rabbitmq:Caller caller) {
    rabbitmq:Error? nackResult = caller->basicNack(multiple = false, requeue = false);
    if nackResult is rabbitmq:Error {
        log:printError("failed to nack message", nackResult);
    }
}

// Parses the delivery content and returns the numeric payload.amount value.
// Returns an error for malformed JSON, a missing payload/amount, or a
// non-numeric amount.
isolated function extractAmount(anydata content) returns decimal|error {
    json parsed = check toJson(content);
    json amountValue = check parsed.payload.amount;

    if amountValue is int {
        return <decimal>amountValue;
    }
    if amountValue is decimal {
        return amountValue;
    }
    if amountValue is float {
        return <decimal>amountValue;
    }
    return error("payload.amount is not numeric");
}

// Normalizes delivery content (raw bytes, a string, or already-decoded data)
// into a json value for inspection.
isolated function toJson(anydata content) returns json|error {
    if content is byte[] {
        string text = check string:fromBytes(content);
        return text.fromJsonString();
    }
    if content is string {
        return content.fromJsonString();
    }
    return content.toJson();
}
