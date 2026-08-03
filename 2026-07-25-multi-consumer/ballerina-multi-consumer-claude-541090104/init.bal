// Module initialization.
//
// Runs after the producer and database clients are constructed but before the
// listeners begin accepting traffic. Verifying database connectivity here means
// the whole module fails fast if any dependency is unreachable, so the service
// only ever starts serving `/health` once every connection is established.

import ballerina/log;

function init() returns error? {
    check pingDatabases();
    log:printInfo("order fulfillment service initialized",
            httpPort = HTTP_PORT, consumerGroup = CONSUMER_GROUP);
}
