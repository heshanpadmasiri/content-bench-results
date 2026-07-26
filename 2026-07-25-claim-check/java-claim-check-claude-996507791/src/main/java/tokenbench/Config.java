package tokenbench;

/**
 * Fixed configuration for the two claim-check services and the benchmark-owned backends.
 */
final class Config {

    private Config() {
    }

    /** Port for Service A (claim producer). */
    static final int SERVICE_A_PORT = 54722;

    /** Port for Service B (claim consumer). */
    static final int SERVICE_B_PORT = 54723;

    /** Redis is already running here with no password on database 0. */
    static final String REDIS_HOST = "127.0.0.1";
    static final int REDIS_PORT = 54724;
    static final int REDIS_DB = 0;

    /** Intermediary endpoint that Service A forwards claimed messages to. */
    static final String INTERMEDIARY_URL = "http://127.0.0.1:54725/claimed-messages";

    /** Final delivery endpoint that Service B forwards rehydrated messages to. */
    static final String FINAL_URL = "http://127.0.0.1:54726/deliveries";

    /** Claims live for five minutes. */
    static final int CLAIM_TTL_SECONDS = 300;

    /** Prefix used for all claim keys stored in Redis. */
    static final String CLAIM_KEY_PREFIX = "claim:";
}
