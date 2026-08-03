import ballerinax/postgresql;
import ballerinax/postgresql.driver as _;
import ballerina/sql;

final postgresql:Client dbClient = check new (
    host = dbHost,
    port = dbPort,
    username = dbUser,
    password = dbPassword,
    database = dbName
);

isolated function lookupAddress(string userId) returns AddressRow|sql:Error {
    sql:ParameterizedQuery selectQuery = `SELECT street, city, state, postal_code AS "postalCode", country FROM user_addresses WHERE user_id = ${userId}`;
    AddressRow|sql:Error addressRow = dbClient->queryRow(selectQuery);
    return addressRow;
}
