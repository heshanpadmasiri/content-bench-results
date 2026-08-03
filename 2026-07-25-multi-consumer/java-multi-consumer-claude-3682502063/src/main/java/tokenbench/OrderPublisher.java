package tokenbench;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/** Wraps a Kafka producer configured for acknowledged, SASL-authenticated writes. */
public final class OrderPublisher {
    private static final Logger LOG = LoggerFactory.getLogger(OrderPublisher.class);

    private final KafkaProducer<String, String> producer;

    public OrderPublisher() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Config.KAFKA_BOOTSTRAP);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15000);
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10000);
        p.put("security.protocol", "SASL_PLAINTEXT");
        p.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        p.put(SaslConfigs.SASL_JAAS_CONFIG, Config.SASL_JAAS_CONFIG);
        this.producer = new KafkaProducer<>(p);
    }

    /**
     * Publish and block until Kafka acknowledges the record.
     *
     * @return true if the broker acknowledged the write.
     */
    public boolean publishAndWait(String topic, String key, String value) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        try {
            producer.send(record).get(12, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            LOG.error("failed to publish to {}: {}", topic, e.getMessage());
            return false;
        }
    }

    /** Verify broker connectivity by fetching metadata for all route topics. */
    public boolean verify() {
        try {
            for (Route r : Route.values()) {
                List<?> partitions = producer.partitionsFor(r.topic);
                if (partitions == null || partitions.isEmpty()) {
                    return false;
                }
            }
            return true;
        } catch (Exception e) {
            LOG.warn("kafka verification failed: {}", e.getMessage());
            return false;
        }
    }

    public void close() {
        try {
            producer.close();
        } catch (Exception ignore) {
            // best effort
        }
    }
}
