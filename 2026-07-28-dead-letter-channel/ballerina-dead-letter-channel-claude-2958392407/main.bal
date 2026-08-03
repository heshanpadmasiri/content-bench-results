import ballerina/http;
import ballerina/log;
import ballerinax/rabbitmq;

// RabbitMQ connection details. Defaults match the benchmark-owned broker
// running at amqp://guest:guest@127.0.0.1:49935/ (guest:guest are the
// RabbitMQ default credentials, so no explicit auth config is required).
configurable string rabbitmqHost = "127.0.0.1";
configurable int rabbitmqPort = 49935;

// Fixed queue names already declared by the benchmark. The source queue is
// configured with a dead letter exchange, so rejected messages are routed to
// the dead-letter queue by RabbitMQ itself.
const string SOURCE_QUEUE = "messages";

// -----------------------------------------------------------------------------
// HTTP readiness endpoint
// -----------------------------------------------------------------------------

listener http:Listener healthListener = new (49934);

service /health on healthListener {
    resource function get .() returns http:Ok {
        return {body: "OK"};
    }
}

// -----------------------------------------------------------------------------
// RabbitMQ consumer (Dead Letter Channel pattern)
// -----------------------------------------------------------------------------

listener rabbitmq:Listener messageListener = new (rabbitmqHost, rabbitmqPort);

@rabbitmq:ServiceConfig {
    queueName: SOURCE_QUEUE,
    // The listener performs an (active) queue declaration on attach. The
    // source queue already exists as a durable queue configured with a dead
    // letter exchange, so we must declare it with equivalent arguments;
    // otherwise RabbitMQ rejects the declaration with a 406 PRECONDITION_FAILED.
    // This is an idempotent re-declaration with identical arguments, not a
    // change to the queue's configuration.
    config: {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: {
            "x-dead-letter-exchange": "token-bench.dead-letters",
            "x-dead-letter-routing-key": "dead-letters"
        }
    },
    // Manual acknowledgements: we ack/nack explicitly per delivery.
    autoAck: false
}
service rabbitmq:Service on messageListener {

    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        decimal? amount = extractAmount(message.content);

        if amount is decimal && amount >= 0d {
            // Zero or positive -> acknowledge.
            rabbitmq:Error? ackResult = caller->basicAck();
            if ackResult is rabbitmq:Error {
                log:printError("Failed to acknowledge message", ackResult);
            }
        } else {
            // Negative amount, malformed message, or missing/non-numeric
            // amount -> reject with requeue disabled so RabbitMQ routes the
            // message through the configured dead letter exchange.
            rabbitmq:Error? nackResult = caller->basicNack(false, false);
            if nackResult is rabbitmq:Error {
                log:printError("Failed to reject message", nackResult);
            }
        }
    }
}

// Parse the raw delivery body and return the numeric payload.amount value, or
// nil when the message is malformed, is not JSON, lacks payload.amount, or
// payload.amount is not a number.
function extractAmount(byte[] content) returns decimal? {
    string|error text = string:fromBytes(content);
    if text !is string {
        return;
    }
    json|error parsed = text.fromJsonString();
    if parsed !is json {
        return;
    }
    json|error payloadField = parsed.payload;
    if payloadField !is json {
        return;
    }
    json|error amountField = payloadField.amount;
    if amountField is int|decimal {
        return <decimal>amountField;
    }
    if amountField is float {
        return <decimal>amountField;
    }
    return;
}
