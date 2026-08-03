// Connection and runtime configuration.

// RabbitMQ broker connection details.
configurable string rabbitmqHost = "127.0.0.1";
configurable int rabbitmqPort = 51750;
configurable string rabbitmqUsername = "guest";
configurable string rabbitmqPassword = "guest";
configurable string rabbitmqVirtualHost = "/";

// HTTP readiness port.
configurable int healthPort = 51749;

// Source queue that already has a dead letter exchange configured.
// This must be a compile-time constant because it is used in the
// `@rabbitmq:ServiceConfig` annotation.
const string SOURCE_QUEUE = "messages";
