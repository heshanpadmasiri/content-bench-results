// Configurable variables. All values default to the benchmark-owned
// infrastructure described in the task, but can be overridden at runtime.

// HTTP ingestion
configurable int httpPort = 60174;

// Kafka connection (SASL_PLAINTEXT / PLAIN)
configurable string kafkaBootstrap = "127.0.0.1:60175";
configurable string kafkaUsername = "tokenbench";
configurable string kafkaPassword = "tokenbench-secret";
configurable string consumerGroup = "token-bench-multi-consumer";

// Kafka topics per fulfillment type
configurable string shipmentTopic = "orders.fulfillment.shipment.v1";
configurable string pickupTopic = "orders.fulfillment.pickup.v1";
configurable string digitalTopic = "orders.fulfillment.digital.v1";

// PostgreSQL connection (shared host/port/credentials, one database per route)
configurable string dbHost = "127.0.0.1";
configurable int dbPort = 60176;
configurable string dbUser = "tokenbench";
configurable string dbPassword = "tokenbench";
configurable string shipmentDb = "shipment_ops";
configurable string pickupDb = "pickup_ops";
configurable string digitalDb = "digital_ops";
