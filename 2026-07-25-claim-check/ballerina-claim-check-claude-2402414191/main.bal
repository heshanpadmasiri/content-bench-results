import ballerinax/redis;
import ballerina/http;

// Module-level, non-configurable state. These are initialized before any
// service starts. A failure here aborts startup (the backends are expected
// to be running).

final redis:Client redisClient = check new ({
    connection: {
        host: redisHost,
        port: redisPort,
        options: {
            database: redisDatabase
        }
    }
});

final http:Client intermediaryClient = check new (intermediaryBaseUrl);

final http:Client finalClient = check new (finalBaseUrl);
