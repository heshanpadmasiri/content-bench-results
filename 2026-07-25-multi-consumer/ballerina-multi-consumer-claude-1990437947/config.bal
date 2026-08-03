// Static connection details for the benchmark-owned Kafka broker and PostgreSQL
// server. These resources already exist and must never be created or mutated
// by this application.

import ballerinax/kafka;

// HTTP ingestion port.
const int HTTP_PORT = 57823;

// Kafka connection details.
const string KAFKA_BOOTSTRAP = "127.0.0.1:57824";
const string KAFKA_GROUP_ID = "token-bench-multi-consumer";
const string KAFKA_USERNAME = "tokenbench";
const string KAFKA_PASSWORD = "tokenbench-secret";

// PostgreSQL connection details. Each fulfillment route uses a distinct logical
// database on the same server.
const string PG_HOST = "127.0.0.1";
const int PG_PORT = 57825;
const string PG_USER = "tokenbench";
const string PG_PASSWORD = "tokenbench";

// Accepted fulfillment types.
const string FT_SHIPMENT = "shipment";
const string FT_STORE_PICKUP = "store_pickup";
const string FT_DIGITAL = "digital";

// A single fulfillment route: the Kafka topic that carries its events and the
// database that stores them.
type Route record {|
    string fulfillmentType;
    string topic;
    string database;
|};

// The three fulfillment routes.
final Route[] & readonly ROUTES = [
    {fulfillmentType: FT_SHIPMENT, topic: "orders.fulfillment.shipment.v1", database: "shipment_ops"},
    {fulfillmentType: FT_STORE_PICKUP, topic: "orders.fulfillment.pickup.v1", database: "pickup_ops"},
    {fulfillmentType: FT_DIGITAL, topic: "orders.fulfillment.digital.v1", database: "digital_ops"}
];

// Kafka SASL/PLAIN authentication shared by the producer and every consumer.
final kafka:AuthenticationConfiguration & readonly KAFKA_AUTH = {
    mechanism: kafka:AUTH_SASL_PLAIN,
    username: KAFKA_USERNAME,
    password: KAFKA_PASSWORD
};

// Resolve the Kafka topic for a validated fulfillment type. Returns () for an
// unknown type (already rejected during validation).
isolated function topicFor(string fulfillmentType) returns string? {
    foreach Route route in ROUTES {
        if route.fulfillmentType == fulfillmentType {
            return route.topic;
        }
    }
    return ();
}
