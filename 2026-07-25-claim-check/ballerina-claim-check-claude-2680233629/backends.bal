import ballerinax/redis;
import ballerina/http;

// Shared Redis client. Redis is running locally with no password on
// 127.0.0.1:59763, database 0. The client connects lazily at module init.
final redis:Client redisClient = check new ({
    connection: {
        host: "127.0.0.1",
        port: 59763,
        options: {
            database: 0
        }
    }
});

// HTTP client for Service A's downstream intermediary.
final http:Client intermediaryClient = check new ("http://127.0.0.1:59764");

// HTTP client for Service B's downstream final delivery endpoint.
final http:Client finalClient = check new ("http://127.0.0.1:59765");

// TTL for stored claims, in seconds (five minutes).
const int CLAIM_TTL_SECONDS = 300;
