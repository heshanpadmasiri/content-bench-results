// Redis connection (already running, no password, db 0).
configurable string redisUri = "redis://127.0.0.1:51643";

// Downstream endpoints owned by the benchmark.
configurable string intermediaryUrl = "http://127.0.0.1:51644";
configurable string intermediaryPath = "/claimed-messages";

configurable string finalUrl = "http://127.0.0.1:51645";
configurable string finalPath = "/deliveries";

// Service ports.
configurable int serviceAPort = 51641;
configurable int serviceBPort = 51642;

// Claim TTL in seconds (five minutes).
configurable int claimTtlSeconds = 300;
