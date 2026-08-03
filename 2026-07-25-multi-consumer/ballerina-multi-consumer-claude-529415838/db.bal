import ballerina/sql;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// Opens a PostgreSQL client for the given logical database with SSL disabled,
// matching the benchmark's `sslmode=disable` requirement.
isolated function openDb(string database) returns postgresql:Client|error {
    postgresql:Options options = {
        ssl: {mode: postgresql:DISABLE}
    };
    return new (
        host = PG_HOST,
        username = PG_USER,
        password = PG_PASSWORD,
        database = database,
        port = PG_PORT,
        options = options
    );
}

// Inserts a fulfillment event idempotently. `event_id` is the primary key, so a
// duplicate delivery is a no-op (ON CONFLICT DO NOTHING) and leaves exactly one
// row. Returns an error only on genuine database failures, which the caller
// retries before committing the Kafka offset.
isolated function insertEvent(postgresql:Client db, FulfillmentEvent event) returns error? {
    postgresql:JsonBinaryValue payload = new (event.payload);
    sql:ParameterizedQuery query = `
        INSERT INTO fulfillment_events
            (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
        VALUES
            (${event.eventId}, ${event.orderId}, ${event.occurredAt}::timestamptz,
             ${event.customerId}, ${event.totalAmount}, ${event.currency}, ${payload})
        ON CONFLICT (event_id) DO NOTHING
    `;
    _ = check db->execute(query);
}

// Verifies connectivity with a trivial round trip.
isolated function pingDb(postgresql:Client db) returns error? {
    int _ = check db->queryRow(`SELECT 1`);
}
