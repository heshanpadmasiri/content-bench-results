package tokenbench;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.params.SetParams;

/**
 * Thin wrapper around a {@link JedisPool} pointed at the benchmark-owned Redis instance.
 * A connection is borrowed per request and returned to the pool afterwards.
 */
final class Redis {

    private final JedisPool pool;

    Redis() {
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(64);
        config.setMaxIdle(16);
        config.setMinIdle(2);
        config.setTestOnBorrow(true);
        this.pool = new JedisPool(config, Config.REDIS_HOST, Config.REDIS_PORT, 2000, null, Config.REDIS_DB);
    }

    /** Store a claim value with a TTL (in seconds). */
    void storeClaim(String key, String value, int ttlSeconds) {
        try (Jedis jedis = pool.getResource()) {
            jedis.set(key, value, new SetParams().ex(ttlSeconds));
        }
    }

    /** Read a claim value, or {@code null} when the key does not exist. */
    String readClaim(String key) {
        try (Jedis jedis = pool.getResource()) {
            return jedis.get(key);
        }
    }

    /** Delete a claim key. */
    void deleteClaim(String key) {
        try (Jedis jedis = pool.getResource()) {
            jedis.del(key);
        }
    }

    void close() {
        pool.close();
    }
}
