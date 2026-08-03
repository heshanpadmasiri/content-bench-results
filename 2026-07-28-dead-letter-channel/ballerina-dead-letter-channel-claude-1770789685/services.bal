import ballerina/http;
import ballerina/log;
import ballerinax/rabbitmq;

// Readiness endpoint. Returns 200 once the service is up.
service /health on new http:Listener(healthPort) {
    resource function get .() returns http:Ok {
        return {body: "OK"};
    }
}

// Dead Letter Channel consumer for the source queue.
//
// Manual acknowledgements are enabled (autoAck: false). Messages with a
// zero/positive `payload.amount` are acked. Negative amounts and malformed
// messages are rejected with requeue disabled, so RabbitMQ routes them through
// the queue's configured dead letter exchange into `dead-letters`.
@rabbitmq:ServiceConfig {
    queueName: sourceQueue,
    // Match the queue's existing declaration so the listener's redeclaration is
    // equivalent (durable + configured dead letter exchange) rather than
    // conflicting.
    config: {
        durable: true,
        arguments: {
            "x-dead-letter-exchange": deadLetterExchange,
            "x-dead-letter-routing-key": deadLetterRoutingKey
        }
    },
    autoAck: false
}
service rabbitmq:Service on messageListener {
    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        decimal|error amount = extractAmount(message.content);

        if amount is error {
            log:printWarn("rejecting malformed message", 'error = amount);
            check caller->basicNack(multiple = false, requeue = false);
            return;
        }

        if amount >= 0d {
            check caller->basicAck();
        } else {
            log:printInfo("dead-lettering negative amount", amount = amount);
            check caller->basicNack(multiple = false, requeue = false);
        }
    }
}
