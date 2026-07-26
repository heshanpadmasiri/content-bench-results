import ballerinax/redis;

// Redis client used at request time for the claim: key space. No password.
final redis:Client redisClient = check new (
    connection = {
        host: redisHost,
        port: redisPort,
        options: {
            database: redisDatabase
        }
    }
);

function claimKey(string messageId) returns string {
    return "claim:" + messageId;
}

// Store only the original userId under claim:<messageId> with a 5-minute TTL.
function storeClaim(string messageId, string userId) returns error? {
    string key = claimKey(messageId = messageId);
    string _ = check redisClient->setEx(key = key, value = userId, expirationTime = claimTtlSeconds);
    return;
}

// Read the stored userId. Returns () when the claim does not exist.
function getClaim(string messageId) returns string|error? {
    string key = claimKey(messageId = messageId);
    string? value = check redisClient->get(key = key);
    return value;
}

// Delete the claim key. Called only after a successful downstream delivery.
function deleteClaim(string messageId) returns error? {
    string key = claimKey(messageId = messageId);
    int _ = check redisClient->del(keys = [key]);
    return;
}
