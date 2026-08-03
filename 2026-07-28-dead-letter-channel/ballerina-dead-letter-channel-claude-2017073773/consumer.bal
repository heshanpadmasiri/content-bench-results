import ballerina/log;
import ballerinax/rabbitmq;

configurable string brokerHost = "127.0.0.1";
configurable int brokerPort = 51192;
configurable string brokerUser = "guest";
configurable string brokerPassword = "guest";
configurable string sourceQueue = "messages";

listener rabbitmq:Listener dlcListener = new (
    brokerHost,
    brokerPort,
    username = brokerUser,
    password = brokerPassword
);

type AmountPayload record {
    decimal amount;
};

type InboundMessage record {
    AmountPayload payload;
};

@rabbitmq:ServiceConfig {
    queueName: sourceQueue,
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
service rabbitmq:Service on dlcListener {

    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        do {
            string textContent = check string:fromBytes(message.content);
            InboundMessage inboundMessage = check textContent.fromJsonStringWithType();
            AmountPayload amountPayload = inboundMessage.payload;
            decimal amountValue = amountPayload.amount;
            if amountValue >= 0d {
                check caller->basicAck();
            } else {
                check caller->basicNack(multiple = false, requeue = false);
            }
        } on fail error cause {
            log:printError("rejecting malformed or invalid message", 'error = cause);
            check caller->basicNack(multiple = false, requeue = false);
        }
    }
}
