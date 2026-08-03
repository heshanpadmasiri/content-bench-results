package tokenbench;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Consumes one route's topic. For each record it validates the event, inserts
 * it into that route's database (retrying transient DB failures), and only then
 * commits the offset. Offsets are committed manually after the database write
 * succeeds, so a crash mid-processing simply replays the record — which is safe
 * because the insert is idempotent on {@code event_id}.
 */
public final class FulfillmentConsumer implements Runnable {

    private final Route route;
    private final Db db;
    private final AtomicBoolean ready = new AtomicBoolean(false);
    private final KafkaConsumer<String, String> consumer;
    private volatile boolean running = true;

    public FulfillmentConsumer(Route route) {
        this.route = route;
        this.db = new Db(route.jdbcUrl);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Config.KAFKA_BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, Config.KAFKA_GROUP);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "consumer-" + route.fulfillmentType);
        props.put("security.protocol", Config.KAFKA_SECURITY_PROTOCOL);
        props.put(SaslConfigs.SASL_MECHANISM, Config.KAFKA_SASL_MECHANISM);
        props.put(SaslConfigs.SASL_JAAS_CONFIG, Config.KAFKA_JAAS_CONFIG);
        this.consumer = new KafkaConsumer<>(props);
    }

    /** Confirms the route's database is reachable before the consumer starts. */
    public void verifyDb() throws Exception {
        db.verifyConnectivity();
    }

    public boolean isReady() {
        return ready.get();
    }

    public Route route() {
        return route;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(Collections.singletonList(route.topic));
            while (running) {
                ConsumerRecords<String, String> records;
                try {
                    records = consumer.poll(Duration.ofMillis(500));
                } catch (WakeupException we) {
                    break;
                }
                // A successful poll means the consumer has joined the group and
                // authenticated: it is now ready.
                ready.set(true);
                for (ConsumerRecord<String, String> record : records) {
                    process(record);
                }
                if (!records.isEmpty()) {
                    commitWithRetry();
                }
            }
        } catch (Exception e) {
            System.err.println("[consumer " + route.fulfillmentType + "] fatal: " + e);
        } finally {
            try {
                consumer.close();
            } catch (Exception ignore) {
                // ignore
            }
            db.close();
        }
    }

    private void process(ConsumerRecord<String, String> record) {
        Event event;
        try {
            event = Event.parse(record.value());
        } catch (ValidationException ve) {
            // Not retryable: a malformed record can never succeed, so skip it
            // (its offset will be committed with the batch) instead of blocking.
            System.err.println("[consumer " + route.fulfillmentType
                    + "] skipping invalid record at offset " + record.offset() + ": " + ve.getMessage());
            return;
        }

        // Retry transient database failures indefinitely with a capped backoff.
        // The offset is not committed until the write has succeeded, so the
        // event is never lost.
        long backoffMs = 200;
        while (running) {
            try {
                db.insert(event);
                return;
            } catch (Exception e) {
                System.err.println("[consumer " + route.fulfillmentType
                        + "] db insert failed for eventId=" + event.eventId + ", retrying: " + e);
                sleep(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 5000);
            }
        }
    }

    private void commitWithRetry() {
        long backoffMs = 200;
        while (running) {
            try {
                consumer.commitSync();
                return;
            } catch (WakeupException we) {
                return;
            } catch (Exception e) {
                System.err.println("[consumer " + route.fulfillmentType
                        + "] offset commit failed, retrying: " + e);
                sleep(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 5000);
            }
        }
    }

    private void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    public void shutdown() {
        running = false;
        consumer.wakeup();
    }
}
