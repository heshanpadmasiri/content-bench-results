import ballerinax/redis;

// Module-level Redis client, initialized before any service starts.
final redis:Client redisClient = check new (
    connection = {
        host: REDIS_HOST,
        port: REDIS_PORT,
        options: {
            database: REDIS_DATABASE
        }
    }
);

// Store the claim value under claim:<messageId> with a TTL.
function storeClaim(string messageId, string userId) returns redis:Error? {
    string claimKey = string `claim:${messageId}`;
    string _ = check redisClient->setEx(key = claimKey, value = userId, expirationTime = CLAIM_TTL_SECONDS);
    return;
}

// Read a claim value; returns () when the key is absent.
function readClaim(string messageId) returns string?|redis:Error {
    string claimKey = string `claim:${messageId}`;
    string? claimValue = check redisClient->get(key = claimKey);
    return claimValue;
}

// Delete a claim key.
function deleteClaim(string messageId) returns redis:Error? {
    string claimKey = string `claim:${messageId}`;
    int _ = check redisClient->del(keys = [claimKey]);
    return;
}
