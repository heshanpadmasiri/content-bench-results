import ballerina/lang.runtime;
import ballerina/log;
import ballerina/sql;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// One PostgreSQL client per fulfillment route. Constructed at module init;
// a failure here aborts startup so the app never runs half-connected.
final postgresql:Client shipmentDb = check new (
    host = dbHost, username = dbUser, password = dbPassword,
    database = shipmentDbName, port = dbPort
);

final postgresql:Client pickupDb = check new (
    host = dbHost, username = dbUser, password = dbPassword,
    database = pickupDbName, port = dbPort
);

final postgresql:Client digitalDb = check new (
    host = dbHost, username = dbUser, password = dbPassword,
    database = digitalDbName, port = dbPort
);

// Idempotent insert keyed on event_id; a duplicate leaves exactly one row.
function insertEvent(postgresql:Client dbClient, OrderEvent event, string payloadText)
        returns sql:ExecutionResult|sql:Error {
    string eventId = event.eventId;
    string orderId = event.orderId;
    string occurredAt = event.occurredAt;
    string customerId = event.customerId;
    decimal totalAmount = event.totalAmount;
    string currency = event.currency;
    sql:ParameterizedQuery insertQuery = `INSERT INTO fulfillment_events
        (event_id, order_id, occurred_at, customer_id, total_amount, currency, payload)
        VALUES (${eventId}, ${orderId}, ${occurredAt}::timestamptz, ${customerId},
                ${totalAmount}, ${currency}, ${payloadText}::jsonb)
        ON CONFLICT (event_id) DO NOTHING`;
    return dbClient->execute(insertQuery);
}

// Retry database failures without losing the event; return only on success.
function insertWithRetry(postgresql:Client dbClient, OrderEvent event, byte[] rawBody)
        returns error? {
    string payloadText = check string:fromBytes(rawBody);
    while true {
        sql:ExecutionResult|sql:Error result = insertEvent(dbClient, event, payloadText);
        if result is sql:ExecutionResult {
            return;
        }
        string eventId = event.eventId;
        log:printError("database insert failed, retrying", 'error = result, eventId = eventId);
        runtime:sleep(1);
    }
}

// Confirm each database connection is live with a trivial round-trip.
function checkDatabases() returns error? {
    int shipmentPing = check shipmentDb->queryRow(`SELECT 1`);
    int pickupPing = check pickupDb->queryRow(`SELECT 1`);
    int digitalPing = check digitalDb->queryRow(`SELECT 1`);
    log:printInfo("database connections ready",
        shipment = shipmentPing, pickup = pickupPing, digital = digitalPing);
}
