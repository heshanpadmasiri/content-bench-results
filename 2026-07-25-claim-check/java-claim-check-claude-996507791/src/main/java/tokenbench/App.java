package tokenbench;

import com.sun.net.httpserver.HttpServer;

/**
 * Entry point. Starts both claim-check services and keeps the process running until it is stopped
 * by the benchmark harness.
 */
public final class App {

    public static void main(String[] args) throws Exception {
        Redis redis = new Redis();

        ServiceA serviceA = new ServiceA(redis);
        ServiceB serviceB = new ServiceB(redis);

        HttpServer serverA = serviceA.start();
        HttpServer serverB = serviceB.start();

        System.out.println("Service A listening on port " + Config.SERVICE_A_PORT);
        System.out.println("Service B listening on port " + Config.SERVICE_B_PORT);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            serverA.stop(0);
            serverB.stop(0);
            redis.close();
        }));

        // Keep the main thread alive while the HTTP server executors handle requests.
        Thread.currentThread().join();
    }
}
