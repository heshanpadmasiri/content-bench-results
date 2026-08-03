import ballerina/log;
import ballerinax/rabbitmq;

const string BROKER_HOST = "127.0.0.1";
const int BROKER_PORT = 51446;
const string BROKER_USERNAME = "guest";
const string BROKER_PASSWORD = "guest";
const string SOURCE_QUEUE = "messages";
const string DEAD_LETTER_EXCHANGE = "token-bench.dead-letters";

type MessagePayload record {
    decimal amount;
};

type SourceMessage record {
    MessagePayload payload;
};

listener rabbitmq:Listener messageListener = new (
    host = BROKER_HOST,
    port = BROKER_PORT,
    username = BROKER_USERNAME,
    password = BROKER_PASSWORD
);

@rabbitmq:ServiceConfig {
    queueName: SOURCE_QUEUE,
    autoAck: false,
    config: {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: {
            "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE,
            "x-dead-letter-routing-key": "dead-letters"
        }
    }
}
service rabbitmq:Service on messageListener {

    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        byte[] messageContent = message.content;
        string|error rawText = string:fromBytes(messageContent);
        if rawText is error {
            log:printWarn("rejecting message with invalid content", 'error = rawText);
            check caller->basicNack(multiple = false, requeue = false);
            return;
        }

        SourceMessage|error parsedMessage = rawText.fromJsonStringWithType(SourceMessage);
        if parsedMessage is error {
            log:printWarn("rejecting malformed message", 'error = parsedMessage);
            check caller->basicNack(multiple = false, requeue = false);
            return;
        }

        MessagePayload messagePayload = parsedMessage.payload;
        decimal amount = messagePayload.amount;
        if amount >= 0d {
            check caller->basicAck(multiple = false);
        } else {
            log:printInfo("rejecting negative-amount message", amount = amount);
            check caller->basicNack(multiple = false, requeue = false);
        }
    }
}
