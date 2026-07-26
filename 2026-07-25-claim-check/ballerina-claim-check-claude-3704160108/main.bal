import ballerinax/redis;
import ballerina/http;

// Shared Redis client used at request time by both services.
final redis:Client redisClient = check new ({connection: redisUri});

// Service A forwards to the intermediary; Service B forwards to the final endpoint.
final http:Client intermediaryClient = check new (intermediaryUrl);
final http:Client finalClient = check new (finalUrl);
