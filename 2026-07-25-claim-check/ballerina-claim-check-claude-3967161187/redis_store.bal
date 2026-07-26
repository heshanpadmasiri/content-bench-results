import ballerinax/redis;

final redis:Client redisClient = check new (
    connection = {
        host: "127.0.0.1",
        port: 50272,
        options: {
            database: 0
        }
    }
);

isolated function claimKey(string messageId) returns string {
    return claimKeyPrefix + messageId;
}

// Store only the original userId under claim:<messageId> with a 5-minute TTL.
isolated function storeClaim(string messageId, string userId) returns error? {
    string key = claimKey(messageId = messageId);
    string _ = check redisClient->setEx(key = key, value = userId, expirationTime = claimTtlSeconds);
}

// Return the stored userId, or () when the claim key does not exist.
isolated function readClaim(string messageId) returns string?|error {
    string key = claimKey(messageId = messageId);
    string? value = check redisClient->get(key = key);
    return value;
}

isolated function deleteClaim(string messageId) returns error? {
    string key = claimKey(messageId = messageId);
    int _ = check redisClient->del(keys = [key]);
}
