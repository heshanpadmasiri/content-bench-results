import ballerina/http;
import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;

// Shape of the incoming message. Both records are open so that any
// additional fields (at the top level or inside `user`) are preserved
// and can be echoed back in the enriched message.
public type MessageInput record {
    UserInput user;
};

public type UserInput record {
    string id;
};

// Address as it should appear on the enriched message.
public type Address record {|
    string street;
    string city;
    string state;
    string postalCode;
    string country;
|};

// Shape of a row in the `user_addresses` table.
public type AddressRow record {|
    string street;
    string city;
    string state;
    string postal_code;
    string country;
|};

// Module level clients, initialized before the service starts.
final postgresql:Client dbClient = check new (
    host = dbHost,
    username = dbUser,
    password = dbPassword,
    database = dbName,
    port = dbPort
);

final http:Client downstreamClient = check new (downstreamUrl);
