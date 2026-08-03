import ballerina/log;
import ballerinax/kafka;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// ---- Shared Kafka authentication ----
final kafka:AuthenticationConfiguration kafkaAuth = {
    mechanism: kafka:AUTH_SASL_PLAIN,
    username: kafkaUsername,
    password: kafkaPassword
};

// ---- Producer (shared across all topics) ----
final kafka:Producer producer = check new (kafkaBootstrap, {
    acks: kafka:ACKS_ALL,
    enableIdempotence: true,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: kafkaAuth
});

// ---- Per-route database clients ----
final postgresql:Client shipmentDb = check new (
    host = dbHost, username = dbUsername, password = dbPassword,
    database = shipmentDatabase, port = dbPort
);
final postgresql:Client pickupDb = check new (
    host = dbHost, username = dbUsername, password = dbPassword,
    database = pickupDatabase, port = dbPort
);
final postgresql:Client digitalDb = check new (
    host = dbHost, username = dbUsername, password = dbPassword,
    database = digitalDatabase, port = dbPort
);

// ---- Routing table: fulfillmentType -> topic + database ----
type Route record {|
    string topic;
    postgresql:Client db;
|};

final string[] & readonly fulfillmentTypes = ["shipment", "store_pickup", "digital"];

// Resolves the topic and database for a fulfillment type. Referencing the final
// isolated client objects keeps this callable from isolated contexts.
isolated function routeFor(string fulfillmentType) returns Route {
    match fulfillmentType {
        "store_pickup" => {
            return {topic: pickupTopic, db: pickupDb};
        }
        "digital" => {
            return {topic: digitalTopic, db: digitalDb};
        }
        _ => {
            return {topic: shipmentTopic, db: shipmentDb};
        }
    }
}

// ---- Readiness flag ----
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

// Creates a manual-commit consumer subscribed to a single topic.
function newConsumer(string topic) returns kafka:Consumer|error =>
    new (kafkaBootstrap, {
        groupId: kafkaGroupId,
        topics: [topic],
        offsetReset: kafka:OFFSET_RESET_EARLIEST,
        autoCommit: false,
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
        auth: kafkaAuth
    });

public function main() returns error? {
    // Verify all three database connections are usable before signalling ready.
    check verifyDb(shipmentDb);
    check verifyDb(pickupDb);
    check verifyDb(digitalDb);

    // Start one consumer per topic, each writing into its route's database.
    foreach string ft in fulfillmentTypes {
        Route route = routeFor(ft);
        kafka:Consumer consumer = check newConsumer(route.topic);
        _ = start consumeLoop(consumer, route.db, route.topic);
    }

    // Producer, databases, and consumers are all initialized and subscribed.
    markReady();
    log:printInfo("multi-consumer order fulfillment service ready");
}
