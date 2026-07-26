import ballerinax/redis;

configurable string redisHost = ?;
configurable int redisPort = ?;
configurable int redisDatabase = ?;

final redis:Client redisClient = check new (
    connection = {
        host: redisHost,
        port: redisPort,
        options: {
            database: redisDatabase
        }
    }
);

const int claimTtlSeconds = 300;

function claimKey(string messageId) returns string {
    return "claim:" + messageId;
}

function storeClaim(string messageId, string userId) returns error? {
    string keyName = claimKey(messageId = messageId);
    _ = check redisClient->setEx(key = keyName, value = userId, expirationTime = claimTtlSeconds);
}

function readClaim(string messageId) returns string?|error {
    string keyName = claimKey(messageId = messageId);
    string? claimValue = check redisClient->get(key = keyName);
    return claimValue;
}

function deleteClaim(string messageId) returns error? {
    string keyName = claimKey(messageId = messageId);
    _ = check redisClient->del(keys = [keyName]);
}
