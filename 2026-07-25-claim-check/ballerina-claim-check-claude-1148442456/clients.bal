import ballerinax/redis;
import ballerina/http;

// Ports for the two Claim Check services.
configurable int serviceAPort = ?;
configurable int serviceBPort = ?;

// Redis connection details (server owned by the benchmark).
configurable string redisHost = ?;
configurable int redisPort = ?;
configurable int redisDatabase = ?;

// Downstream base URLs. The resource paths are appended in each service.
configurable string intermediaryBaseUrl = ?;
configurable string finalBaseUrl = ?;

// Claim key prefix and TTL (five minutes) shared by both services.
const string claimKeyPrefix = "claim:";
const int claimTtlSeconds = 300;

// Redis client shared by both services, connected at module init and used
// on every request. Never used as an in-memory substitute.
final redis:Client redisClient = check new (
    connection = {
        host: redisHost,
        port: redisPort,
        options: {
            database: redisDatabase
        }
    }
);

// HTTP client that forwards claimed messages from Service A to the intermediary.
final http:Client intermediaryClient = check new (intermediaryBaseUrl);

// HTTP client that forwards restored messages from Service B to the final endpoint.
final http:Client finalClient = check new (finalBaseUrl);
