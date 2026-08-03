package tokenbench;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Wraps a Kafka producer configured with the benchmark's SASL credentials.
 * Publishes the exact raw request body as the record value, keyed by eventId,
 * and waits for the broker acknowledgement.
 */
public final class Publisher implements AutoCloseable {

    private final KafkaProducer<String, byte[]> producer;

    public Publisher() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Config.KAFKA_BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 15000);
        props.put("security.protocol", Config.KAFKA_SECURITY_PROTOCOL);
        props.put(SaslConfigs.SASL_MECHANISM, Config.KAFKA_SASL_MECHANISM);
        props.put(SaslConfigs.SASL_JAAS_CONFIG, Config.KAFKA_JAAS_CONFIG);
        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Verifies broker connectivity by forcing a metadata fetch for each topic.
     * Throws if the broker is unreachable or authentication fails.
     */
    public void verifyConnectivity() {
        for (Route route : Route.values()) {
            producer.partitionsFor(route.topic);
        }
    }

    /**
     * Publishes the raw body to the topic keyed by eventId and blocks for the ack.
     *
     * @return true if the broker acknowledged the record.
     */
    public boolean publish(String topic, String eventId, String rawBody) {
        byte[] value = rawBody.getBytes(StandardCharsets.UTF_8);
        try {
            producer.send(new ProducerRecord<>(topic, eventId, value)).get(15, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            System.err.println("[publisher] failed to publish eventId=" + eventId + ": " + e);
            return false;
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
