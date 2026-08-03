import ballerina/http;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// Fixed connection details owned by the benchmark environment.
final postgresql:Client dbClient = check new (
    host = "127.0.0.1",
    port = 58721,
    database = "tokenbench",
    username = "tokenbench",
    password = "tokenbench"
);

final http:Client downstreamClient = check new ("http://127.0.0.1:58722");

listener http:Listener messageListener = new (58720);
