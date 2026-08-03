import ballerina/constraint;
import ballerina/log;
import ballerinax/kafka;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// ---------------------------------------------------------------------------
// Domain types
// ---------------------------------------------------------------------------

// The three accepted fulfillment routes. cloneWithType rejects any other value.
enum FulfillmentType {
    SHIPMENT = "shipment",
    STORE_PICKUP = "store_pickup",
    DIGITAL = "digital"
}

// Shape of an incoming order event. It is an open record so additional
// properties are preserved, and readonly so it is safe to share across strands.
// Structural, enum, numeric and constraint validation are all performed by the
// runtime via `constraint:validate`; RFC 3339 validation is done separately.
public type OrderEvent readonly & record {
    @constraint:String {minLength: 1}
    string eventId;
    @constraint:String {minLength: 1}
    string orderId;
    string occurredAt;
    @constraint:String {minLength: 1}
    string customerId;
    FulfillmentType fulfillmentType;
    @constraint:Number {minValue: 0}
    decimal totalAmount;
    @constraint:String {pattern: re `^[A-Z]{3}$`}
    string currency;
};

// ---------------------------------------------------------------------------
// Module level infrastructure (initialized before any service starts)
// ---------------------------------------------------------------------------

// One Kafka producer used by the HTTP ingestion path. `ACKS_ALL` makes the
// broker acknowledge only after the record is fully replicated.
final kafka:Producer orderProducer = check new (kafkaBootstrap, {
    acks: kafka:ACKS_ALL,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        mechanism: kafka:AUTH_SASL_PLAIN,
        username: kafkaUsername,
        password: kafkaPassword
    }
});

// One PostgreSQL client per logical database.
final postgresql:Client shipmentDbClient = check new (
    host = dbHost, username = dbUser, password = dbPassword,
    database = shipmentDb, port = dbPort
);
final postgresql:Client pickupDbClient = check new (
    host = dbHost, username = dbUser, password = dbPassword,
    database = pickupDb, port = dbPort
);
final postgresql:Client digitalDbClient = check new (
    host = dbHost, username = dbUser, password = dbPassword,
    database = digitalDb, port = dbPort
);

// One Kafka consumer per topic. Auto commit is disabled so offsets are only
// committed after the database write succeeds.
final kafka:Consumer shipmentConsumer = check new (kafkaBootstrap, consumerConfig());
final kafka:Consumer pickupConsumer = check new (kafkaBootstrap, consumerConfig());
final kafka:Consumer digitalConsumer = check new (kafkaBootstrap, consumerConfig());

// Readiness flag flipped to true once every dependency is confirmed healthy.
// Only ever touched inside a `lock`, so it is safe to read from the service.
isolated boolean ready = false;

isolated function markReady() {
    lock {
        ready = true;
    }
}

isolated function isReady() returns boolean {
    lock {
        return ready;
    }
}

// ---------------------------------------------------------------------------
// Startup
// ---------------------------------------------------------------------------

// `main` always runs to completion before the HTTP service begins accepting
// requests, so once it returns the readiness flag is authoritative.
public function main() returns error? {
    // 1. Confirm every database connection works.
    check verifyDb(shipmentDbClient);
    check verifyDb(pickupDbClient);
    check verifyDb(digitalDbClient);

    // 2. Confirm Kafka connectivity from the producer side.
    _ = check orderProducer->getTopicPartitions(shipmentTopic);

    // 3. Subscribe each consumer to its topic (this establishes the connection).
    check shipmentConsumer->subscribe(shipmentTopic);
    check pickupConsumer->subscribe(pickupTopic);
    check digitalConsumer->subscribe(digitalTopic);

    // 4. Launch the three consumer loops concurrently in the background.
    _ = start runConsumer(shipmentConsumer, shipmentDbClient, "shipment");
    _ = start runConsumer(pickupConsumer, pickupDbClient, "store_pickup");
    _ = start runConsumer(digitalConsumer, digitalDbClient, "digital");

    // 5. Everything is up: report ready.
    markReady();
    log:printInfo("order fulfillment service ready; three consumers running");
}
