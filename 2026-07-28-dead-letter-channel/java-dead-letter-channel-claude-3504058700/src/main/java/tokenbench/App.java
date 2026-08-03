package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Dead Letter Channel consumer.
 *
 * <p>Consumes from the {@code messages} queue. Messages whose {@code payload.amount}
 * is zero or positive are acknowledged. Messages whose amount is negative — as well
 * as malformed messages or messages without a numeric amount — are rejected with
 * requeue disabled so that RabbitMQ routes them through the queue's configured dead
 * letter exchange into {@code dead-letters} (attaching {@code x-death} metadata).
 *
 * <p>A minimal HTTP server exposes {@code GET /health} for readiness once the
 * consumer is actively consuming.
 */
public class App {

    private static final String AMQP_URI = "amqp://guest:guest@127.0.0.1:53212/";
    private static final String SOURCE_QUEUE = "messages";
    private static final int HEALTH_PORT = 53211;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final AtomicBoolean READY = new AtomicBoolean(false);

    public static void main(String[] args) throws Exception {
        HttpServer health = startHealthServer();

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(AMQP_URI);
        // A trailing-slash URI parses the vhost as "" ; the broker uses the default "/".
        factory.setVirtualHost("/");
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(2000);

        Connection connection = factory.newConnection("dead-letter-consumer");
        Channel channel = connection.createChannel();

        // Only one unacked delivery in flight at a time keeps handling predictable.
        channel.basicQos(20);

        boolean autoAck = false;
        channel.basicConsume(SOURCE_QUEUE, autoAck, new DefaultConsumer(channel) {
            @Override
            public void handleDelivery(String consumerTag, Envelope envelope,
                                       AMQP.BasicProperties properties, byte[] body) {
                long tag = envelope.getDeliveryTag();
                try {
                    if (isPositiveOrZeroAmount(body)) {
                        channel.basicAck(tag, false);
                    } else {
                        // Reject without requeue -> routed via the dead letter exchange.
                        channel.basicReject(tag, false);
                    }
                } catch (IOException e) {
                    // Channel-level failure while acking; nothing more we can safely do here.
                    System.err.println("Failed to settle delivery " + tag + ": " + e.getMessage());
                }
            }
        });

        READY.set(true);
        System.out.println("Consuming from '" + SOURCE_QUEUE + "'; health on :" + HEALTH_PORT);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            READY.set(false);
            try {
                channel.close();
            } catch (Exception ignored) {
            }
            try {
                connection.close();
            } catch (Exception ignored) {
            }
            health.stop(0);
        }));

        // Keep the JVM alive for the lifetime of the application.
        Thread.currentThread().join();
    }

    /**
     * Returns true when the body is valid JSON with a numeric {@code payload.amount}
     * that is zero or positive. Any malformed input, missing field, or non-numeric /
     * negative amount returns false so the message is dead-lettered.
     */
    private static boolean isPositiveOrZeroAmount(byte[] body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            if (root == null || !root.isObject()) {
                return false;
            }
            JsonNode payload = root.get("payload");
            if (payload == null || !payload.isObject()) {
                return false;
            }
            JsonNode amount = payload.get("amount");
            if (amount == null || !amount.isNumber()) {
                return false;
            }
            return amount.decimalValue().signum() >= 0;
        } catch (Exception e) {
            return false;
        }
    }

    private static HttpServer startHealthServer() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(HEALTH_PORT), 0);
        server.createContext("/health", exchange -> {
            byte[] response;
            int status;
            if (READY.get()) {
                response = "{\"status\":\"ok\"}".getBytes(StandardCharsets.UTF_8);
                status = 200;
            } else {
                response = "{\"status\":\"starting\"}".getBytes(StandardCharsets.UTF_8);
                status = 503;
            }
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, response.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(response);
            }
        });
        server.setExecutor(null);
        server.start();
        return server;
    }
}
