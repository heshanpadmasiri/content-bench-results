// Readiness flag, flipped true only after Kafka, all databases and all
// consumers are confirmed ready. Guarded by a lock so it is isolation-safe.
isolated boolean serviceReady = false;

isolated function markReady() {
    lock {
        serviceReady = true;
    }
}

isolated function isReady() returns boolean {
    lock {
        return serviceReady;
    }
}
