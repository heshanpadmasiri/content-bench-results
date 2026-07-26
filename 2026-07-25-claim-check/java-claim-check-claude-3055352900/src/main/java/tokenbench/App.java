package tokenbench;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Entry point. Starts Service A and Service B on their fixed ports and keeps
 * both listeners running concurrently for the lifetime of the process.
 */
public class App {

    public static void main(String[] args) throws IOException {
        // Reject bodies that carry extra content after the first JSON value
        // (e.g. "{...} {}") instead of silently ignoring the trailing tokens.
        ObjectMapper mapper = new ObjectMapper()
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

        JedisPool redis = buildRedisPool();

        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
        Forwarder forwarder = new Forwarder(httpClient);

        ExecutorService executor = Executors.newCachedThreadPool();

        HttpServer serviceA = HttpServer.create(new InetSocketAddress("0.0.0.0", Config.SERVICE_A_PORT), 0);
        serviceA.createContext("/health", new HealthHandler());
        serviceA.createContext("/messages", new ServiceA(mapper, redis, forwarder));
        serviceA.setExecutor(executor);

        HttpServer serviceB = HttpServer.create(new InetSocketAddress("0.0.0.0", Config.SERVICE_B_PORT), 0);
        serviceB.createContext("/health", new HealthHandler());
        serviceB.createContext("/messages", new ServiceB(mapper, redis, forwarder));
        serviceB.setExecutor(executor);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            serviceA.stop(0);
            serviceB.stop(0);
            executor.shutdownNow();
            redis.close();
        }));

        serviceA.start();
        serviceB.start();

        System.out.println("Service A listening on port " + Config.SERVICE_A_PORT);
        System.out.println("Service B listening on port " + Config.SERVICE_B_PORT);
    }

    private static JedisPool buildRedisPool() {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(64);
        poolConfig.setMaxIdle(16);
        poolConfig.setMinIdle(2);
        poolConfig.setTestOnBorrow(true);
        return new JedisPool(
                poolConfig,
                Config.REDIS_HOST,
                Config.REDIS_PORT,
                2000,   // connection/socket timeout (ms)
                null,   // no password
                Config.REDIS_DB);
    }

    /** Readiness probe: 200 once the listener is accepting requests. */
    static final class HealthHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                Http.sendEmpty(exchange, 405);
                return;
            }
            Http.sendText(exchange, 200, "OK");
        }
    }
}
