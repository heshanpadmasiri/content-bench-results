// Fixed contract values for the Claim Check services and their backends.
// These ports and URLs are part of the benchmark contract, so they are
// declared as constants rather than configurables (which cannot carry
// defaults and would fail at runtime without a supplied Config.toml).

const int serviceAPort = 61659;
const int serviceBPort = 61660;

const string redisHost = "127.0.0.1";
const int redisPort = 61661;
const int redisDatabase = 0;
const int claimTtlSeconds = 300;

const string intermediaryBaseUrl = "http://127.0.0.1:61662";
const string intermediaryPath = "/claimed-messages";

const string finalBaseUrl = "http://127.0.0.1:61663";
const string finalPath = "/deliveries";
