// Fixed infrastructure configuration for the multi-consumer order fulfillment
// service. All values are owned by the benchmark and must not change.

const int HTTP_PORT = 57195;

// Kafka connection.
const string KAFKA_BOOTSTRAP = "127.0.0.1:57196";
const string KAFKA_USERNAME = "tokenbench";
const string KAFKA_PASSWORD = "tokenbench-secret";
const string KAFKA_GROUP = "token-bench-multi-consumer";

// Kafka topics per fulfillment type.
const string TOPIC_SHIPMENT = "orders.fulfillment.shipment.v1";
const string TOPIC_PICKUP = "orders.fulfillment.pickup.v1";
const string TOPIC_DIGITAL = "orders.fulfillment.digital.v1";

// PostgreSQL connection (single server, one logical database per route).
const string PG_HOST = "127.0.0.1";
const int PG_PORT = 57197;
const string PG_USER = "tokenbench";
const string PG_PASSWORD = "tokenbench";
const string DB_SHIPMENT = "shipment_ops";
const string DB_PICKUP = "pickup_ops";
const string DB_DIGITAL = "digital_ops";

// Valid fulfillment types.
const string FT_SHIPMENT = "shipment";
const string FT_PICKUP = "store_pickup";
const string FT_DIGITAL = "digital";
