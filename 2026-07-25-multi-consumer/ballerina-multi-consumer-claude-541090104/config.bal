// Central configuration for the order fulfillment service.
// All infrastructure is owned by the benchmark; these values only describe how
// to connect to the already-running Kafka broker and PostgreSQL instance.

import ballerinax/kafka;
import ballerinax/postgresql;

// ---- HTTP ----
const int HTTP_PORT = 56425;

// ---- Kafka ----
const string KAFKA_BOOTSTRAP = "127.0.0.1:56426";
const string KAFKA_USERNAME = "tokenbench";
const string KAFKA_PASSWORD = "tokenbench-secret";
const string CONSUMER_GROUP = "token-bench-multi-consumer";

const string TOPIC_SHIPMENT = "orders.fulfillment.shipment.v1";
const string TOPIC_PICKUP = "orders.fulfillment.pickup.v1";
const string TOPIC_DIGITAL = "orders.fulfillment.digital.v1";

// ---- PostgreSQL ----
const string PG_HOST = "127.0.0.1";
const int PG_PORT = 56427;
const string PG_USER = "tokenbench";
const string PG_PASSWORD = "tokenbench";

const string DB_SHIPMENT = "shipment_ops";
const string DB_PICKUP = "pickup_ops";
const string DB_DIGITAL = "digital_ops";

// Shared authentication block used by both the producer and the consumers.
final kafka:AuthenticationConfiguration & readonly KAFKA_AUTH = {
    mechanism: kafka:AUTH_SASL_PLAIN,
    username: KAFKA_USERNAME,
    password: KAFKA_PASSWORD
};

// The infrastructure runs without TLS, so SSL is explicitly disabled to mirror
// the `sslmode=disable` given in the PostgreSQL connection URLs.
final postgresql:Options & readonly PG_OPTIONS = {
    ssl: {mode: postgresql:DISABLE}
};

// The three valid fulfillment types and where each one is routed.
type FulfillmentRoute record {|
    string 'type;
    string topic;
|};

// Maps a `fulfillmentType` to its Kafka topic. Returns `()` for unknown types.
isolated function topicFor(string fulfillmentType) returns string? {
    match fulfillmentType {
        "shipment" => {
            return TOPIC_SHIPMENT;
        }
        "store_pickup" => {
            return TOPIC_PICKUP;
        }
        "digital" => {
            return TOPIC_DIGITAL;
        }
    }
    return ();
}
