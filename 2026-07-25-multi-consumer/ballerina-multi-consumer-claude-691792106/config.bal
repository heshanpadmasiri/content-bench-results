// HTTP
configurable int httpPort = 61399;

// Kafka
configurable string kafkaBootstrap = "127.0.0.1:61400";
configurable string kafkaUsername = "tokenbench";
configurable string kafkaPassword = "tokenbench-secret";
configurable string kafkaGroupId = "token-bench-multi-consumer";

// Kafka topics per fulfillment type
configurable string shipmentTopic = "orders.fulfillment.shipment.v1";
configurable string pickupTopic = "orders.fulfillment.pickup.v1";
configurable string digitalTopic = "orders.fulfillment.digital.v1";

// PostgreSQL
configurable string dbHost = "127.0.0.1";
configurable int dbPort = 61401;
configurable string dbUsername = "tokenbench";
configurable string dbPassword = "tokenbench";

configurable string shipmentDatabase = "shipment_ops";
configurable string pickupDatabase = "pickup_ops";
configurable string digitalDatabase = "digital_ops";
