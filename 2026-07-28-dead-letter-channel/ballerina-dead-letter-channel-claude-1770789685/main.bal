import ballerinax/rabbitmq;

// Shared RabbitMQ listener used by the consumer service. Bound to the broker
// declared by the benchmark; the queue itself is already declared, so this only
// establishes the connection used for consuming.
listener rabbitmq:Listener messageListener = new (
    host = rabbitmqHost,
    port = rabbitmqPort,
    connectionData = {
        username: rabbitmqUsername,
        password: rabbitmqPassword,
        virtualHost: rabbitmqVirtualHost
    }
);
