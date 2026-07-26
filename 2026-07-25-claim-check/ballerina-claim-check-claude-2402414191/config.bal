// Configurable values. Defaults are the fixed values required by the
// Claim Check benchmark, so the application runs correctly with no Config.toml.

// Service listener ports.
configurable int servicePortA = 51136;
configurable int servicePortB = 51137;

// Redis connection (no password, database 0).
configurable string redisHost = "127.0.0.1";
configurable int redisPort = 51138;
configurable int redisDatabase = 0;

// Claim TTL in seconds (five minutes).
configurable int claimTtlSeconds = 300;

// Downstream endpoints. Base URLs are combined with the fixed paths below.
configurable string intermediaryBaseUrl = "http://127.0.0.1:51139";
configurable string finalBaseUrl = "http://127.0.0.1:51140";

// Fixed downstream paths.
const string INTERMEDIARY_PATH = "/claimed-messages";
const string FINAL_PATH = "/deliveries";

// Redis key prefix for claims.
const string CLAIM_KEY_PREFIX = "claim:";
