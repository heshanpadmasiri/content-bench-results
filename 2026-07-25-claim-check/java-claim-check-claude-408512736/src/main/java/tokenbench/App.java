package tokenbench;

import java.util.concurrent.CountDownLatch;

import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Entry point. Starts both claim-check services and keeps the process alive so
 * that Service A (port 53744) and Service B (port 53745) run concurrently.
 */
public final class App {

    private static final String REDIS_HOST = "127.0.0.1";
    private static final int REDIS_PORT = 53746;
    private static final int REDIS_DB = 0;

    private static final int SERVICE_A_PORT = 53744;
    private static final int SERVICE_B_PORT = 53745;

    public static void main(String[] args) throws Exception {
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(64);
        config.setMaxIdle(16);
        config.setMinIdle(2);
        config.setTestOnBorrow(true);

        JedisPool pool = new JedisPool(config, REDIS_HOST, REDIS_PORT, 2000, null, REDIS_DB);

        ServiceA serviceA = new ServiceA(SERVICE_A_PORT, pool);
        ServiceB serviceB = new ServiceB(SERVICE_B_PORT, pool);

        serviceA.start();
        serviceB.start();

        System.out.println("Service A listening on port " + SERVICE_A_PORT);
        System.out.println("Service B listening on port " + SERVICE_B_PORT);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            serviceA.stop();
            serviceB.stop();
            pool.close();
        }));

        // Block the main thread forever; the benchmark stops the process externally.
        new CountDownLatch(1).await();
    }
}
