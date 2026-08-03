package tokenbench;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Consumes one topic, decodes and validates each record, persists it
 * idempotently, and commits the offset only after the database write succeeds.
 * Runs on its own thread.
 */
public final class FulfillmentConsumer implements Runnable {
    private static final Logger LOG = LoggerFactory.getLogger(FulfillmentConsumer.class);

    private final Route route;
    private final EventStore store;
    private final Readiness readiness;
    // Parse with the same strictness as ingestion so a record that violates the
    // contract (e.g. trailing tokens producing invalid JSON) is treated as
    // invalid and skipped rather than deterministically failing forever.
    private final ObjectMapper mapper = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private volatile boolean running = true;
    private volatile KafkaConsumer<String, String> consumer;

    public FulfillmentConsumer(Route route, EventStore store, Readiness readiness) {
        this.route = route;
        this.store = store;
        this.readiness = readiness;
    }

    private Properties consumerProps() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Config.KAFKA_BOOTSTRAP);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, Config.CONSUMER_GROUP);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put("security.protocol", "SASL_PLAINTEXT");
        p.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        p.put(SaslConfigs.SASL_JAAS_CONFIG, Config.SASL_JAAS_CONFIG);
        return p;
    }

    @Override
    public void run() {
        // Ensure the route's database is reachable before we start consuming.
        while (running && !store.verify()) {
            LOG.warn("[{}] database not ready yet, retrying", route.topic);
            sleep(500);
        }
        if (!running) {
            return;
        }
        readiness.setDbReady(route, true);

        consumer = new KafkaConsumer<>(consumerProps());
        consumer.subscribe(List.of(route.topic));

        boolean announced = false;
        try {
            while (running) {
                ConsumerRecords<String, String> records;
                try {
                    records = consumer.poll(Duration.ofMillis(500));
                } catch (WakeupException we) {
                    break;
                }
                if (!announced) {
                    // A completed poll means the consumer has joined the group.
                    readiness.setConsumerReady(route, true);
                    announced = true;
                }
                for (ConsumerRecord<String, String> record : records) {
                    if (!running) {
                        break;
                    }
                    processRecord(record);
                }
            }
        } finally {
            try {
                consumer.close();
            } catch (Exception ignore) {
                // best effort
            }
        }
    }

    private void processRecord(ConsumerRecord<String, String> record) {
        String raw = record.value();
        EventValidator.Result result;
        try {
            JsonNode root = mapper.readValue(raw, JsonNode.class);
            result = EventValidator.validate(root, raw);
        } catch (Exception parseError) {
            result = EventValidator.Result.fail("unparseable JSON: " + parseError.getMessage());
        }

        if (!result.ok()) {
            // Invalid records cannot be persisted; skip and advance past them.
            LOG.warn("[{}] skipping invalid record at offset {}: {}",
                    record.topic(), record.offset(), result.error);
            commit(record);
            return;
        }

        // Retry transient database failures indefinitely (with backoff) so the
        // event is never lost. The offset is committed only after a successful
        // write. A deterministic "data exception" (SQLState class 22) can never
        // succeed against the fixed schema, so skip it instead of blocking the
        // partition forever.
        long backoff = 200;
        while (running) {
            try {
                store.insert(result.event);
                break;
            } catch (SQLException e) {
                String state = e.getSQLState();
                if (state != null && state.startsWith("22")) {
                    LOG.error("[{}] non-retryable data error for event {} (offset {}), skipping: {}",
                            record.topic(), result.event.eventId, record.offset(), e.getMessage());
                    break;
                }
                LOG.warn("[{}] insert failed for event {} (offset {}), retrying: {}",
                        record.topic(), result.event.eventId, record.offset(), e.getMessage());
                sleep(backoff);
                backoff = Math.min(backoff * 2, 5000);
            } catch (Exception e) {
                LOG.warn("[{}] insert failed for event {} (offset {}), retrying: {}",
                        record.topic(), result.event.eventId, record.offset(), e.getMessage());
                sleep(backoff);
                backoff = Math.min(backoff * 2, 5000);
            }
        }
        if (running) {
            commit(record);
        }
    }

    private void commit(ConsumerRecord<String, String> record) {
        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
        Map<TopicPartition, OffsetAndMetadata> offsets =
                Collections.singletonMap(tp, new OffsetAndMetadata(record.offset() + 1));
        try {
            consumer.commitSync(offsets);
        } catch (Exception e) {
            LOG.warn("[{}] offset commit failed at {}: {}", record.topic(), record.offset(), e.getMessage());
        }
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    public void shutdown() {
        running = false;
        KafkaConsumer<String, String> c = consumer;
        if (c != null) {
            c.wakeup();
        }
    }
}
