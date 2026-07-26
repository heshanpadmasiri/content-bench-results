// Configurable values. Sensible defaults are provided so the project runs
// against the benchmark-owned backends without extra configuration.

// Redis backend (no password, database 0).
configurable string redisHost = "127.0.0.1";
configurable int redisPort = 52041;
configurable int redisDatabase = 0;

// Downstream endpoints.
configurable string intermediaryUrl = "http://127.0.0.1:52042";
configurable string finalUrl = "http://127.0.0.1:52043";

// Listener ports.
configurable int serviceAPort = 52039;
configurable int serviceBPort = 52040;

// Claim TTL: five minutes.
configurable int claimTtlSeconds = 300;
