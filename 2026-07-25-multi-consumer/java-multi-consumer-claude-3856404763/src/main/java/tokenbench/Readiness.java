package tokenbench;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tracks readiness of every subsystem. {@code GET /health} only reports ready
 * once the Kafka connection, all three database connections, and all three
 * consumers are up.
 */
public final class Readiness {

    private final AtomicBoolean kafkaReady = new AtomicBoolean(false);
    private final ConcurrentHashMap<Config.Route, Boolean> dbReady = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Config.Route, Boolean> consumerReady = new ConcurrentHashMap<>();

    public void setKafkaReady(boolean v) {
        kafkaReady.set(v);
    }

    public void setDbReady(Config.Route route, boolean v) {
        dbReady.put(route, v);
    }

    public void setConsumerReady(Config.Route route, boolean v) {
        consumerReady.put(route, v);
    }

    public boolean isReady() {
        if (!kafkaReady.get()) {
            return false;
        }
        for (Config.Route r : Config.Route.values()) {
            if (!Boolean.TRUE.equals(dbReady.get(r))) {
                return false;
            }
            if (!Boolean.TRUE.equals(consumerReady.get(r))) {
                return false;
            }
        }
        return true;
    }
}
