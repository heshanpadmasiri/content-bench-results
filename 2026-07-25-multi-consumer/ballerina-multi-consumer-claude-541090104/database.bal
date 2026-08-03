// PostgreSQL persistence for fulfillment events.
//
// One client per logical database, matching the three fulfillment routes. The
// clients are created at module initialization; if any connection cannot be
// established the module fails to start and the service never reports ready.

import ballerina/sql;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

final postgresql:Client shipmentDb = check new (
    host = PG_HOST, username = PG_USER, password = PG_PASSWORD,
    database = DB_SHIPMENT, port = PG_PORT, options = PG_OPTIONS
);

final postgresql:Client pickupDb = check new (
    host = PG_HOST, username = PG_USER, password = PG_PASSWORD,
    database = DB_PICKUP, port = PG_PORT, options = PG_OPTIONS
);

final postgresql:Client digitalDb = check new (
    host = PG_HOST, username = PG_USER, password = PG_PASSWORD,
    database = DB_DIGITAL, port = PG_PORT, options = PG_OPTIONS
);

// Inserts a validated event into the given database's `fulfillment_events`
// table. Idempotency is guaranteed by `ON CONFLICT (event_id) DO NOTHING`, so a
// duplicate delivery leaves exactly one row. The complete event is stored in the
// JSONB `payload` column verbatim.
isolated function insertEvent(postgresql:Client db, OrderEvent event) returns sql:Error? {
    sql:ParameterizedQuery query = `
        INSERT INTO fulfillment_events
            (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
        VALUES
            (${event.eventId}, ${event.orderId}, ${event.occurredAt}::timestamptz,
             ${event.customerId}, ${event.totalAmount}, ${event.currency},
             ${new postgresql:JsonBinaryValue(event.raw)})
        ON CONFLICT (event_id) DO NOTHING`;
    _ = check db->execute(query);
}

// Verifies connectivity to all three databases with a lightweight query.
isolated function pingDatabases() returns error? {
    int _ = check shipmentDb->queryRow(`SELECT 1`);
    int _ = check pickupDb->queryRow(`SELECT 1`);
    int _ = check digitalDb->queryRow(`SELECT 1`);
}
