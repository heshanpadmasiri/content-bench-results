import ballerina/http;
import ballerinax/rabbitmq;

// HTTP listener used only for readiness checks.
listener http:Listener healthListener = new (healthPort);

service /health on healthListener {
    // GET /health -> 200 OK once the service is up.
    resource function get .() returns http:Ok {
        return {body: "ready"};
    }
}

// RabbitMQ listener connected to the broker. Consuming starts automatically
// when the module initializes and keeps running for the lifetime of the app.
listener rabbitmq:Listener messagesListener = new (rabbitmqHost, rabbitmqPort,
    connectionData = {
        username: rabbitmqUsername,
        password: rabbitmqPassword,
        virtualHost: rabbitmqVirtualHost
    }
);

// Manual acknowledgement consumer implementing the Dead Letter Channel pattern.
// Rejected messages are routed by RabbitMQ through the queue's configured
// dead letter exchange (requeue disabled), never published directly.
// The queue already exists (declared by the broker owner) as a durable queue
// with a dead letter exchange. We declare it with identical arguments so the
// declaration is idempotent/equivalent and never conflicts.
@rabbitmq:ServiceConfig {
    queueName: SOURCE_QUEUE,
    autoAck: false,
    config: {
        durable: true,
        arguments: {
            "x-dead-letter-exchange": "token-bench.dead-letters",
            "x-dead-letter-routing-key": "dead-letters"
        }
    }
}
service rabbitmq:Service on messagesListener {

    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        if isAcceptable(message.content) {
            check caller->basicAck();
        } else {
            check caller->basicNack(multiple = false, requeue = false);
        }
    }
}
