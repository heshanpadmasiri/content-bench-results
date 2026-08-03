// RabbitMQ broker connection settings. Defaults match the benchmark broker.
configurable string rabbitmqHost = "127.0.0.1";
configurable int rabbitmqPort = 52391;
configurable string rabbitmqUsername = "guest";
configurable string rabbitmqPassword = "guest";
configurable string rabbitmqVirtualHost = "/";

// Source queue that the consumer subscribes to.
configurable string sourceQueue = "messages";

// Existing declaration arguments of the source queue. The listener redeclares
// the queue on startup, so these must match the broker's declaration exactly
// (equivalent redeclaration) to avoid a PRECONDITION_FAILED error. Do not change
// these to different values.
configurable string deadLetterExchange = "token-bench.dead-letters";
configurable string deadLetterRoutingKey = "dead-letters";

// Readiness HTTP server port.
configurable int healthPort = 52390;
