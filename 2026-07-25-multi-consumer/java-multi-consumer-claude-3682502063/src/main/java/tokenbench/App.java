package tokenbench;

import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * Asynchronous multi-consumer order fulfillment service.
 *
 * <p>Exposes {@code POST /orders} (validate + publish to Kafka) and
 * {@code GET /health}, and runs one consumer per fulfillment topic that persists
 * events idempotently into the route's PostgreSQL database.
 */
public final class App {
    private static final Logger LOG = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws Exception {
        Readiness readiness = new Readiness();

        // Kafka producer for ingestion.
        OrderPublisher publisher = new OrderPublisher();

        // One database store per route.
        Map<Route, EventStore> stores = new EnumMap<>(Route.class);
        for (Route r : Route.values()) {
            stores.put(r, new EventStore(r.jdbcUrl));
        }

        // Start the three consumers concurrently.
        List<FulfillmentConsumer> consumers = new ArrayList<>();
        List<Thread> consumerThreads = new ArrayList<>();
        for (Route r : Route.values()) {
            FulfillmentConsumer c = new FulfillmentConsumer(r, stores.get(r), readiness);
            consumers.add(c);
            Thread t = new Thread(c, "consumer-" + r.fulfillmentType);
            t.setDaemon(true);
            consumerThreads.add(t);
            t.start();
        }

        // Verify Kafka connectivity in the background, then mark it ready.
        Thread kafkaReadyThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                if (publisher.verify()) {
                    readiness.setKafkaReady(true);
                    LOG.info("kafka connection ready");
                    return;
                }
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "kafka-readiness");
        kafkaReadyThread.setDaemon(true);
        kafkaReadyThread.start();

        // HTTP server.
        HttpServer server = HttpServer.create(new InetSocketAddress(Config.HTTP_PORT), 0);
        server.createContext("/orders", new OrdersHandler(publisher));
        server.createContext("/health", new HealthHandler(readiness));
        server.setExecutor(Executors.newFixedThreadPool(16));
        server.start();
        LOG.info("HTTP server listening on port {}", Config.HTTP_PORT);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("shutting down");
            server.stop(0);
            for (FulfillmentConsumer c : consumers) {
                c.shutdown();
            }
            for (Thread t : consumerThreads) {
                try {
                    t.join(3000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            publisher.close();
            for (EventStore s : stores.values()) {
                s.close();
            }
        }));

        // Keep the main thread alive.
        Thread.currentThread().join();
    }
}
