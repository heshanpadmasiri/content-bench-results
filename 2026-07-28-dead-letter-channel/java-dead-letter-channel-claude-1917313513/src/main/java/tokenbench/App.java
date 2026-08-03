package tokenbench;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.sun.net.httpserver.HttpServer;

/**
 * HTTP readiness server + RabbitMQ consumer implementing the Dead Letter
 * Channel pattern.
 *
 * <p>Consumes from the {@code messages} queue with manual acknowledgements.
 * Messages whose {@code payload.amount} is zero or positive are acknowledged.
 * Messages whose amount is negative, and any malformed message (or one lacking
 * a numeric {@code payload.amount}), are rejected with {@code requeue=false} so
 * that RabbitMQ routes them through the source queue's configured dead letter
 * exchange onto the {@code dead-letters} queue.
 */
public final class App {

    private static final int HTTP_PORT = 52852;
    private static final String AMQP_URI = "amqp://guest:guest@127.0.0.1:52853/";
    private static final String SOURCE_QUEUE = "messages";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private App() {
    }

    public static void main(String[] args) throws Exception {
        AtomicBoolean ready = new AtomicBoolean(false);

        HttpServer httpServer = startHttpServer(ready);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(AMQP_URI);
        // The URI's trailing "/" parses to an empty vhost; the broker owns the
        // default "/" vhost, so pin it explicitly.
        factory.setVirtualHost("/");
        // Survive transient broker blips for the lifetime of the app.
        factory.setAutomaticRecoveryEnabled(true);
        factory.setTopologyRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(2000);

        Connection connection = factory.newConnection("token-bench-consumer");
        Channel channel = connection.createChannel();

        // Passive check: fail fast if the expected queue is missing, without
        // redeclaring it (which could clash with the broker-owned arguments).
        channel.queueDeclarePassive(SOURCE_QUEUE);

        // One unacked delivery at a time keeps behaviour predictable.
        channel.basicQos(1);

        boolean autoAck = false;
        channel.basicConsume(SOURCE_QUEUE, autoAck, new DefaultConsumer(channel) {
            @Override
            public void handleDelivery(String consumerTag, Envelope envelope,
                    AMQP.BasicProperties properties, byte[] body) throws IOException {
                long deliveryTag = envelope.getDeliveryTag();
                if (shouldAck(body)) {
                    channel.basicAck(deliveryTag, false);
                } else {
                    // Reject without requeue -> routed via the dead letter exchange.
                    channel.basicReject(deliveryTag, false);
                }
            }
        });

        ready.set(true);
        System.out.println("Consumer started on queue '" + SOURCE_QUEUE
                + "'; health endpoint ready on port " + HTTP_PORT);

        CountDownLatch shutdown = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            ready.set(false);
            closeQuietly(channel, connection, httpServer);
            shutdown.countDown();
        }));

        shutdown.await();
    }

    /**
     * Decide whether a delivery should be acknowledged. Returns {@code true}
     * only for well-formed messages carrying a numeric {@code payload.amount}
     * that is zero or positive.
     */
    static boolean shouldAck(byte[] body) {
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
            return amount.doubleValue() >= 0.0;
        } catch (Exception e) {
            // Malformed JSON or unreadable body.
            return false;
        }
    }

    private static HttpServer startHttpServer(AtomicBoolean ready) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(HTTP_PORT), 0);
        server.createContext("/health", exchange -> {
            byte[] response;
            int status;
            if (ready.get()) {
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

    private static void closeQuietly(Channel channel, Connection connection, HttpServer httpServer) {
        try {
            if (channel != null && channel.isOpen()) {
                channel.close();
            }
        } catch (Exception ignored) {
            // best effort
        }
        try {
            if (connection != null && connection.isOpen()) {
                connection.close();
            }
        } catch (Exception ignored) {
            // best effort
        }
        if (httpServer != null) {
            httpServer.stop(0);
        }
    }
}
