package tokenbench;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;

/**
 * A single-topic consumer. Validates each record, inserts it idempotently into
 * its route's PostgreSQL database, and commits the offset only after the insert
 * succeeds. Database failures are retried without advancing offsets so no event
 * is lost.
 */
public final class FulfillmentConsumer implements Runnable {

    private static final Logger LOG = LoggerFactory.getLogger(FulfillmentConsumer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Duration POLL = Duration.ofMillis(500);

    private final Config.Route route;
    private final EventStore store;
    private final Readiness readiness;
    private final KafkaConsumer<byte[], byte[]> consumer;
    private volatile boolean running = true;
    private volatile boolean firstPollDone = false;

    public FulfillmentConsumer(Config.Route route, EventStore store, Readiness readiness) {
        this.route = route;
        this.store = store;
        this.readiness = readiness;
        this.consumer = new KafkaConsumer<>(consumerProps(route));
    }

    private static Properties consumerProps(Config.Route route) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Config.KAFKA_BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, Config.CONSUMER_GROUP);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        // Distinct client id per topic within the shared group.
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "token-bench-consumer-" + route.fulfillmentType);
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, Config.KAFKA_SECURITY_PROTOCOL);
        props.put(SaslConfigs.SASL_MECHANISM, Config.KAFKA_SASL_MECHANISM);
        props.put(SaslConfigs.SASL_JAAS_CONFIG, Config.SASL_JAAS_CONFIG);
        return props;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(Collections.singletonList(route.topic));
            while (running) {
                ConsumerRecords<byte[], byte[]> records;
                try {
                    records = consumer.poll(POLL);
                } catch (WakeupException we) {
                    break;
                }
                if (!firstPollDone) {
                    // Subscription established and broker reachable: consumer is ready.
                    firstPollDone = true;
                    readiness.setConsumerReady(route, true);
                }
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    if (!running) {
                        break;
                    }
                    boolean processed = processWithRetry(record);
                    if (!processed) {
                        // Persistent failure: rewind to this offset and re-poll later.
                        consumer.seek(new TopicPartition(record.topic(), record.partition()),
                                record.offset());
                        break;
                    }
                    commit(record);
                }
            }
        } catch (Exception e) {
            LOG.error("[{}] consumer loop terminated", route.fulfillmentType, e);
        } finally {
            try {
                consumer.close(Duration.ofSeconds(5));
            } catch (Exception ignore) {
                // best effort
            }
        }
    }

    /**
     * Validates and inserts a record, retrying transient DB failures. Returns
     * false only if the record could not be persisted after all retries (so the
     * offset must not advance). Invalid records are skipped (return true) since
     * they cannot be inserted and must not block the partition.
     */
    private boolean processWithRetry(ConsumerRecord<byte[], byte[]> record) {
        byte[] value = record.value();
        if (value == null) {
            LOG.warn("[{}] skipping record with null value at offset {}",
                    route.fulfillmentType, record.offset());
            return true;
        }
        EventValidator.Result result = EventValidator.validate(value);
        if (!result.valid) {
            LOG.warn("[{}] skipping invalid record at offset {}: {}",
                    route.fulfillmentType, record.offset(), result.error);
            return true;
        }

        int attempt = 0;
        while (running) {
            attempt++;
            try {
                store.insert(result, new String(value, java.nio.charset.StandardCharsets.UTF_8));
                return true;
            } catch (Exception e) {
                if (attempt >= 5) {
                    LOG.error("[{}] db insert failed after {} attempts for event {}; will re-poll",
                            route.fulfillmentType, attempt, result.eventId, e);
                    return false;
                }
                LOG.warn("[{}] db insert attempt {} failed for event {}: {}",
                        route.fulfillmentType, attempt, result.eventId, e.getMessage());
                sleep(200L * attempt);
            }
        }
        return false;
    }

    private void commit(ConsumerRecord<byte[], byte[]> record) {
        Map<TopicPartition, OffsetAndMetadata> offsets = Collections.singletonMap(
                new TopicPartition(record.topic(), record.partition()),
                new OffsetAndMetadata(record.offset() + 1));
        try {
            consumer.commitSync(offsets);
        } catch (Exception e) {
            LOG.warn("[{}] offset commit failed at offset {}: {}",
                    route.fulfillmentType, record.offset(), e.getMessage());
        }
    }

    private void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void shutdown() {
        running = false;
        consumer.wakeup();
    }
}
