package tokenbench;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

/** Wraps the Kafka producer used by HTTP ingestion. */
public final class OrderProducer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaProducer<byte[], byte[]> producer;

    public OrderProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Config.KAFKA_BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10000);
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, Config.KAFKA_SECURITY_PROTOCOL);
        props.put(SaslConfigs.SASL_MECHANISM, Config.KAFKA_SASL_MECHANISM);
        props.put(SaslConfigs.SASL_JAAS_CONFIG, Config.SASL_JAAS_CONFIG);

        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Verifies connectivity by forcing a metadata fetch for every topic.
     * Throws if the broker cannot be reached.
     */
    public void verifyConnection() {
        for (Config.Route route : Config.Route.values()) {
            producer.partitionsFor(route.topic);
        }
    }

    /**
     * Publishes the raw body to the given topic keyed by eventId and blocks
     * until Kafka acknowledges the record.
     */
    public RecordMetadata publishSync(String topic, String eventId, byte[] rawBody) throws Exception {
        byte[] key = eventId.getBytes(StandardCharsets.UTF_8);
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, key, rawBody);
        return producer.send(record).get();
    }

    @Override
    public void close() {
        try {
            producer.close();
        } catch (Exception e) {
            LOG.warn("error closing producer", e);
        }
    }
}
