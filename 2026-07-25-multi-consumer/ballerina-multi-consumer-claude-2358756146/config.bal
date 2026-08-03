const string KAFKA_BOOTSTRAP_SERVER = "127.0.0.1:59076";
const string KAFKA_SASL_USERNAME = "tokenbench";
const string KAFKA_SASL_PASSWORD = "tokenbench-secret";
const string KAFKA_CONSUMER_GROUP = "token-bench-multi-consumer";

const string SHIPMENT_TOPIC = "orders.fulfillment.shipment.v1";
const string PICKUP_TOPIC = "orders.fulfillment.pickup.v1";
const string DIGITAL_TOPIC = "orders.fulfillment.digital.v1";

const string POSTGRES_HOST = "127.0.0.1";
const int POSTGRES_PORT = 59077;
const string POSTGRES_USERNAME = "tokenbench";
const string POSTGRES_PASSWORD = "tokenbench";

const string SHIPMENT_DATABASE = "shipment_ops";
const string PICKUP_DATABASE = "pickup_ops";
const string DIGITAL_DATABASE = "digital_ops";

const int HTTP_PORT = 59075;

const string FULFILLMENT_SHIPMENT = "shipment";
const string FULFILLMENT_STORE_PICKUP = "store_pickup";
const string FULFILLMENT_DIGITAL = "digital";
