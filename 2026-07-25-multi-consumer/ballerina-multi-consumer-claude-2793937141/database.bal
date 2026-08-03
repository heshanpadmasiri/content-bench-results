import ballerina/sql;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

final postgresql:Client shipmentDb = check new (
    host = dbHost, port = dbPort, username = dbUsername,
    password = dbPassword, database = shipmentDatabase
);

final postgresql:Client pickupDb = check new (
    host = dbHost, port = dbPort, username = dbUsername,
    password = dbPassword, database = pickupDatabase
);

final postgresql:Client digitalDb = check new (
    host = dbHost, port = dbPort, username = dbUsername,
    password = dbPassword, database = digitalDatabase
);

// Insert the event idempotently. event_id is the primary key, so a duplicate
// delivery leaves exactly one row. The full raw event is stored in payload.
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
    return;
}

function pingDb(postgresql:Client dbClient) returns error? {
    int _ = check dbClient->queryRow(`SELECT 1`);
    return;
}
