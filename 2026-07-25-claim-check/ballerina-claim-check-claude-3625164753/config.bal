// Fixed ports and endpoints mandated by the benchmark contract.
const int SERVICE_A_PORT = 60482;
const int SERVICE_B_PORT = 60483;

const string INTERMEDIARY_URL = "http://127.0.0.1:60485";
const string INTERMEDIARY_PATH = "/claimed-messages";

const string FINAL_URL = "http://127.0.0.1:60486";
const string FINAL_PATH = "/deliveries";

const string REDIS_HOST = "127.0.0.1";
const int REDIS_PORT = 60484;
const int REDIS_DATABASE = 0;

// Five-minute TTL, in seconds.
const int CLAIM_TTL_SECONDS = 300;
