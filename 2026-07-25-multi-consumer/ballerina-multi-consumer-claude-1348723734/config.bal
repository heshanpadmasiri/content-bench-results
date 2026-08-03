// Kafka connection configuration (SASL_PLAINTEXT / PLAIN).
configurable string kafkaBootstrap = "127.0.0.1:62751";
configurable string kafkaUsername = "tokenbench";
configurable string kafkaPassword = "tokenbench-secret";
configurable string kafkaGroupId = "token-bench-multi-consumer";

// PostgreSQL connection configuration.
configurable string pgHost = "127.0.0.1";
configurable int pgPort = 62752;
configurable string pgUser = "tokenbench";
configurable string pgPassword = "tokenbench";

// HTTP ingestion port.
configurable int httpPort = 62750;

// Fulfillment routing tables.
const string TOPIC_SHIPMENT = "orders.fulfillment.shipment.v1";
const string TOPIC_PICKUP = "orders.fulfillment.pickup.v1";
const string TOPIC_DIGITAL = "orders.fulfillment.digital.v1";

const string DB_SHIPMENT = "shipment_ops";
const string DB_PICKUP = "pickup_ops";
const string DB_DIGITAL = "digital_ops";
