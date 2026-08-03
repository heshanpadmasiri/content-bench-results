import ballerina/http;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// Module-level clients. Both are initialized before the service starts.
final postgresql:Client dbClient = check new (
    host = dbHost,
    username = dbUser,
    password = dbPassword,
    database = dbName,
    port = dbPort
);

final http:Client downstreamClient = check new (downstreamBaseUrl);
