import ballerinax/redis;
import ballerina/http;

// Fixed backend coordinates owned by the benchmark.
const string redisHost = "127.0.0.1";
const int redisPort = 50557;
const int redisDatabase = 0;
const int claimTtlSeconds = 300;

const string intermediaryUrl = "http://127.0.0.1:50558";
const string finalUrl = "http://127.0.0.1:50559";

// Module-level clients, initialized before any service declaration.
final redis:Client redisClient = check new (
    connection = {
        host: redisHost,
        port: redisPort,
        options: {
            database: redisDatabase
        }
    }
);

final http:Client intermediaryClient = check new (intermediaryUrl);
final http:Client finalClient = check new (finalUrl);
