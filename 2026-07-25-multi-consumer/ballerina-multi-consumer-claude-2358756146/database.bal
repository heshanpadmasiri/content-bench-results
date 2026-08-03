import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;
import ballerina/sql;

final postgresql:Client shipmentDb = check new (
    host = POSTGRES_HOST,
    username = POSTGRES_USERNAME,
    password = POSTGRES_PASSWORD,
    database = SHIPMENT_DATABASE,
    port = POSTGRES_PORT
);

final postgresql:Client pickupDb = check new (
    host = POSTGRES_HOST,
    username = POSTGRES_USERNAME,
    password = POSTGRES_PASSWORD,
    database = PICKUP_DATABASE,
    port = POSTGRES_PORT
);

final postgresql:Client digitalDb = check new (
    host = POSTGRES_HOST,
    username = POSTGRES_USERNAME,
    password = POSTGRES_PASSWORD,
    database = DIGITAL_DATABASE,
    port = POSTGRES_PORT
);

// Idempotent insert keyed on event_id. A duplicate event leaves exactly one row.
// `rawPayload` is the complete event JSON, stored in the jsonb payload column.
function insertEvent(postgresql:Client dbClient, OrderEvent event, string rawPayload) returns error? {
    string eventId = event.eventId;
    string orderId = event.orderId;
    string occurredAt = event.occurredAt;
    string customerId = event.customerId;
    decimal totalAmount = event.totalAmount;
    string currency = event.currency;

    sql:ParameterizedQuery insertQuery = `INSERT INTO fulfillment_events
        (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
        VALUES (${eventId}, ${orderId}, ${occurredAt}::timestamptz, ${customerId},
                ${totalAmount}, ${currency}, ${rawPayload}::jsonb)
        ON CONFLICT (event_id) DO NOTHING`;
    _ = check dbClient->execute(insertQuery);
}

function pingDatabase(postgresql:Client dbClient) returns error? {
    int _ = check dbClient->queryRow(`SELECT 1`);
}
