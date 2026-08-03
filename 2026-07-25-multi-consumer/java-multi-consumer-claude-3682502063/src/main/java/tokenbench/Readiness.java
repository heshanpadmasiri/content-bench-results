package tokenbench;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tracks readiness of every component. {@code GET /health} succeeds only once
 * the Kafka connection, all three database connections, and all three consumers
 * are ready.
 */
public final class Readiness {
    private final AtomicBoolean kafkaReady = new AtomicBoolean(false);
    private final Map<Route, AtomicBoolean> dbReady = new EnumMap<>(Route.class);
    private final Map<Route, AtomicBoolean> consumerReady = new EnumMap<>(Route.class);

    public Readiness() {
        for (Route r : Route.values()) {
            dbReady.put(r, new AtomicBoolean(false));
            consumerReady.put(r, new AtomicBoolean(false));
        }
    }

    public void setKafkaReady(boolean v) {
        kafkaReady.set(v);
    }

    public void setDbReady(Route r, boolean v) {
        dbReady.get(r).set(v);
    }

    public void setConsumerReady(Route r, boolean v) {
        consumerReady.get(r).set(v);
    }

    public boolean isReady() {
        if (!kafkaReady.get()) {
            return false;
        }
        for (Route r : Route.values()) {
            if (!dbReady.get(r).get() || !consumerReady.get(r).get()) {
                return false;
            }
        }
        return true;
    }
}
