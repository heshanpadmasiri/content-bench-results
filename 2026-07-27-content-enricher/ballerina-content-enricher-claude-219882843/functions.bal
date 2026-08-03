import ballerina/sql;

// Looks up the address for a user. Returns `sql:NoRowsError` when no row exists.
isolated function lookupAddress(string userId) returns AddressRow|sql:Error {
    return dbClient->queryRow(
        `SELECT street, city, state, postal_code AS "postalCode", country
         FROM user_addresses WHERE user_id = ${userId}`
    );
}
