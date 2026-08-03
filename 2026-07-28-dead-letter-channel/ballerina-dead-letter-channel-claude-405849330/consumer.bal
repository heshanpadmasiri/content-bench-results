import ballerina/log;
import ballerinax/rabbitmq;

configurable string brokerHost = "127.0.0.1";
configurable int brokerPort = 50841;
configurable string brokerUser = "guest";
configurable string brokerPassword = "guest";
configurable string deadLetterExchange = "token-bench.dead-letters";
configurable string deadLetterRoutingKey = "dead-letters";

const string sourceQueue = "messages";

// Payload carries the numeric amount inspected for routing decisions.
type PayloadData record {
    decimal amount;
};

// Inbound message shape; open records tolerate any extra fields.
type IncomingMessage record {
    PayloadData payload;
};

listener rabbitmq:Listener messageListener = new (
    host = brokerHost,
    port = brokerPort,
    username = brokerUser,
    password = brokerPassword
);

@rabbitmq:ServiceConfig {
    queueName: sourceQueue,
    autoAck: false,
    config: {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: {
            "x-dead-letter-exchange": deadLetterExchange,
            "x-dead-letter-routing-key": deadLetterRoutingKey
        }
    }
}
service rabbitmq:Service on messageListener {

    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        string|error messageBody = string:fromBytes(message.content);
        if messageBody is error {
            log:printWarn("failed to decode message body, rejecting");
            check caller->basicNack(multiple = false, requeue = false);
            return;
        }

        IncomingMessage|error parsedMessage = messageBody.fromJsonStringWithType(IncomingMessage);
        if parsedMessage is error {
            log:printWarn("malformed message or missing numeric amount, rejecting");
            check caller->basicNack(multiple = false, requeue = false);
            return;
        }

        decimal amountValue = parsedMessage.payload.amount;
        if amountValue >= 0d {
            check caller->basicAck();
        } else {
            log:printInfo("negative amount, dead-lettering message");
            check caller->basicNack(multiple = false, requeue = false);
        }
    }
}
