import ballerina/http;
import ballerinax/redis;

// Module-level, non-configurable clients. These are initialized during module
// init (before any listener starts). If any client fails to initialize, module
// init fails and the process exits.
final redis:Client redisClient = check new (connection = {
    host: redisHost,
    port: redisPort,
    options: {database: redisDatabase}
});

final http:Client intermediaryClient = check new (intermediaryUrl);

final http:Client finalClient = check new (finalUrl);
