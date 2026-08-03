package tokenbench;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * Asynchronous multi-consumer order fulfillment service.
 *
 * <p>Starts an HTTP server ({@code POST /orders}, {@code GET /health}), a Kafka
 * producer for ingestion, and three concurrent consumers — one per fulfillment
 * route — that persist events idempotently into their PostgreSQL database.
 */
public final class App {

    private static final Logger LOG = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        Readiness readiness = new Readiness();

        // Producer for HTTP ingestion.
        OrderProducer producer = new OrderProducer();

        // Per-route database stores.
        Map<Config.Route, EventStore> stores = new EnumMap<>(Config.Route.class);
        for (Config.Route route : Config.Route.values()) {
            stores.put(route, new EventStore(route));
        }

        // HTTP server first so /health can answer (503 until everything is ready).
        HttpApi http = new HttpApi(producer, readiness);
        http.start();

        // Consumers, one thread per route.
        List<FulfillmentConsumer> consumers = new ArrayList<>();
        List<Thread> consumerThreads = new ArrayList<>();
        for (Config.Route route : Config.Route.values()) {
            FulfillmentConsumer consumer = new FulfillmentConsumer(route, stores.get(route), readiness);
            consumers.add(consumer);
            Thread t = new Thread(consumer, "consumer-" + route.fulfillmentType);
            t.setDaemon(false);
            consumerThreads.add(t);
            t.start();
        }

        // Background readiness probing for Kafka + databases.
        Thread probe = new Thread(() -> probeReadiness(producer, stores, readiness), "readiness-probe");
        probe.setDaemon(true);
        probe.start();

        // Graceful shutdown.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("shutting down");
            for (FulfillmentConsumer c : consumers) {
                c.shutdown();
            }
            for (Thread t : consumerThreads) {
                try {
                    t.join(6000);
                } catch (InterruptedException ignore) {
                    Thread.currentThread().interrupt();
                }
            }
            http.close();
            producer.close();
            for (EventStore s : stores.values()) {
                s.close();
            }
        }, "shutdown-hook"));

        LOG.info("order fulfillment service started");

        // Keep the main thread alive.
        for (Thread t : consumerThreads) {
            t.join();
        }
    }

    private static void probeReadiness(OrderProducer producer,
                                       Map<Config.Route, EventStore> stores,
                                       Readiness readiness) {
        boolean kafkaOk = false;
        Map<Config.Route, Boolean> dbOk = new EnumMap<>(Config.Route.class);
        while (true) {
            if (!kafkaOk) {
                try {
                    producer.verifyConnection();
                    kafkaOk = true;
                    readiness.setKafkaReady(true);
                    LOG.info("kafka connection ready");
                } catch (Exception e) {
                    LOG.warn("kafka not ready yet: {}", e.getMessage());
                }
            }
            for (Config.Route route : Config.Route.values()) {
                if (!Boolean.TRUE.equals(dbOk.get(route))) {
                    try {
                        stores.get(route).verifyConnection();
                        dbOk.put(route, true);
                        readiness.setDbReady(route, true);
                        LOG.info("database ready for {}", route.fulfillmentType);
                    } catch (Exception e) {
                        LOG.warn("database not ready for {}: {}", route.fulfillmentType, e.getMessage());
                    }
                }
            }
            boolean allDb = dbOk.size() == Config.Route.values().length
                    && dbOk.values().stream().allMatch(Boolean::booleanValue);
            if (kafkaOk && allDb) {
                return;
            }
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
