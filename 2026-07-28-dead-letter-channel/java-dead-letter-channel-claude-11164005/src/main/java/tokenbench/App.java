package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * RabbitMQ consumer implementing the Dead Letter Channel pattern.
 *
 * <p>Consumes from the {@code messages} queue using manual acknowledgements.
 * Messages with a non-negative {@code payload.amount} are acknowledged;
 * messages with a negative amount, or that are malformed / missing a numeric
 * amount, are rejected with requeue disabled so RabbitMQ routes them through
 * the queue's configured dead letter exchange to {@code dead-letters}.
 *
 * <p>An HTTP readiness endpoint is exposed at {@code GET /health} on port 53030.
 */
public class App {

    static final String SOURCE_QUEUE = "messages";
    static final String HOST = "127.0.0.1";
    static final int PORT = 53031;
    static final String USERNAME = "guest";
    static final String PASSWORD = "guest";
    static final String VHOST = "/";
    static final int HEALTH_PORT = 53030;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        AtomicBoolean ready = new AtomicBoolean(false);

        // Start the readiness endpoint immediately so /health is reachable.
        HealthServer health = new HealthServer(HEALTH_PORT, ready);
        health.start();

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USERNAME);
        factory.setPassword(PASSWORD);
        factory.setVirtualHost(VHOST);
        // Keep consuming across transient broker/network hiccups for the
        // lifetime of the application.
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(2000);

        Connection connection = factory.newConnection("token-bench-consumer");
        Channel channel = connection.createChannel();

        // Process one delivery at a time; do not redeclare the queue (it is
        // already declared with a dead letter exchange by the benchmark).
        channel.basicQos(20);

        DeliverCallback onDeliver = (consumerTag, delivery) -> {
            long tag = delivery.getEnvelope().getDeliveryTag();
            try {
                if (accepts(delivery.getBody())) {
                    channel.basicAck(tag, false);
                } else {
                    // Reject with requeue disabled -> dead letter exchange.
                    channel.basicReject(tag, false);
                }
            } catch (Exception e) {
                // Any processing failure -> reject to the dead letter exchange.
                try {
                    channel.basicReject(tag, false);
                } catch (Exception ignored) {
                    // Channel likely closed; recovery will re-establish it.
                }
            }
        };

        channel.basicConsume(SOURCE_QUEUE, false, onDeliver, consumerTag -> { });

        ready.set(true);
        System.out.println("Consumer started on queue '" + SOURCE_QUEUE
                + "'; /health ready on port " + HEALTH_PORT);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            ready.set(false);
            health.stop();
            try {
                channel.close();
            } catch (Exception ignored) {
            }
            try {
                connection.close();
            } catch (Exception ignored) {
            }
        }));

        // Keep the application alive for the lifetime of the process.
        Thread.currentThread().join();
    }

    /**
     * Returns {@code true} when the message should be acknowledged (kept),
     * i.e. it parses as JSON with a numeric {@code payload.amount} that is
     * zero or positive. Returns {@code false} for negative amounts and for
     * any malformed message or missing/non-numeric amount.
     */
    static boolean accepts(byte[] body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            if (root == null || !root.isObject()) {
                return false;
            }
            JsonNode amount = root.path("payload").path("amount");
            if (!amount.isNumber()) {
                return false;
            }
            return amount.doubleValue() >= 0.0;
        } catch (Exception e) {
            return false;
        }
    }
}
