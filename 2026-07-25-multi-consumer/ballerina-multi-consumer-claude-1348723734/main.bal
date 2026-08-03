import ballerinax/kafka;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// Kafka producer for HTTP ingestion. acks=all so publishes block until acknowledged.
final kafka:Producer producer = check new (kafkaBootstrap, {
    acks: kafka:ACKS_ALL,
    securityProtocol: kafka:PROTOCOL_SASL_PLAINTEXT,
    auth: {
        mechanism: kafka:AUTH_SASL_PLAIN,
        username: kafkaUsername,
        password: kafkaPassword
    }
});

// One PostgreSQL connection per route.
final postgresql:Client shipmentDb = check new (
    host = pgHost, username = pgUser, password = pgPassword, database = DB_SHIPMENT, port = pgPort
);
final postgresql:Client pickupDb = check new (
    host = pgHost, username = pgUser, password = pgPassword, database = DB_PICKUP, port = pgPort
);
final postgresql:Client digitalDb = check new (
    host = pgHost, username = pgUser, password = pgPassword, database = DB_DIGITAL, port = pgPort
);

// One consumer listener per topic, all in the shared consumer group.
listener kafka:Listener shipmentListener = new (kafkaBootstrap, consumerConfig(TOPIC_SHIPMENT));
listener kafka:Listener pickupListener = new (kafkaBootstrap, consumerConfig(TOPIC_PICKUP));
listener kafka:Listener digitalListener = new (kafkaBootstrap, consumerConfig(TOPIC_DIGITAL));

// Readiness flag flipped on once producer + databases are connected.
isolated boolean ready = false;

isolated function isReady() returns boolean {
    lock {
        return ready;
    }
}

public function main() {
    // Reaching main() means all `check new` initializations above succeeded:
    // the producer, all three databases, and all three consumer listeners are ready.
    lock {
        ready = true;
    }
}
