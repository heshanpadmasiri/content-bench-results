// Shared Kafka producer and PostgreSQL clients, plus the readiness gate used by
// the health endpoint. Module-level client variables connect eagerly during
// module initialization; init() then verifies every database connection and
// starts the consumers before flipping the readiness flag.

import ballerina/log;
import ballerina/sql;
import ballerinax/kafka;
import ballerinax/postgresql;
// Bundles the PostgreSQL JDBC driver into the executable.
import ballerinax/postgresql.driver as _;

// Kafka producer. acks = ALL so that sendWithMetadata only returns once the
// record is fully acknowledged by the broker.
final kafka:Producer kafkaProducer = initProducer();

// One PostgreSQL client per fulfillment database.
final postgresql:Client shipmentDb = initDb("shipment_ops");
final postgresql:Client pickupDb = initDb("pickup_ops");
final postgresql:Client digitalDb = initDb("digital_ops");

// Readiness gate. Set to true only after Kafka, all databases, and all
// consumers are confirmed ready.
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

// Resolve the database client for a fulfillment database name.
isolated function dbFor(string database) returns postgresql:Client {
    match database {
        "shipment_ops" => {
            return shipmentDb;
        }
        "pickup_ops" => {
            return pickupDb;
        }
        _ => {
            return digitalDb;
        }
    }
}

isolated function initProducer() returns kafka:Producer {
    kafka:Producer|kafka:Error producer = new (KAFKA_BOOTSTRAP, {
        acks: kafka:ACKS_ALL,
        auth: KAFKA_AUTH,
        securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT
    });
    if producer is kafka:Error {
        panic error("failed to initialize Kafka producer", producer);
    }
    return producer;
}

isolated function initDb(string database) returns postgresql:Client {
    postgresql:Client|sql:Error db = new (
        host = PG_HOST,
        username = PG_USER,
        password = PG_PASSWORD,
        database = database,
        port = PG_PORT,
        options = {ssl: {mode: postgresql:DISABLE}}
    );
    if db is sql:Error {
        panic error("failed to initialize PostgreSQL client for " + database, db);
    }
    return db;
}

// Verify a database connection is usable.
isolated function pingDb(postgresql:Client db, string database) returns error? {
    int _ = check db->queryRow(`SELECT 1`);
    log:printInfo("database connection ready", database = database);
}

// Module initialization. Runs to completion before the HTTP listener starts
// accepting requests, so /health can only ever observe a fully wired system.
function init() returns error? {
    // Confirm every database connection.
    foreach Route route in ROUTES {
        check pingDb(dbFor(route.database), route.database);
    }

    // Start one consumer per topic/route.
    foreach Route route in ROUTES {
        check startConsumer(route);
    }

    markReady();
    log:printInfo("service ready", httpPort = HTTP_PORT);
}
