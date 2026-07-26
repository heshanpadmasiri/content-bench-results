package tokenbench;

/**
 * Fixed wiring for the Claim Check benchmark. All ports and endpoints are
 * pinned by the benchmark harness.
 */
public final class Config {

    private Config() {
    }

    /** Service A (claim producer) listen port. */
    public static final int SERVICE_A_PORT = 52922;

    /** Service B (claim consumer) listen port. */
    public static final int SERVICE_B_PORT = 52923;

    /** Redis coordinates (already running, no password, database 0). */
    public static final String REDIS_HOST = "127.0.0.1";
    public static final int REDIS_PORT = 52924;
    public static final int REDIS_DB = 0;

    /** Claim TTL: five minutes, in seconds. */
    public static final long CLAIM_TTL_SECONDS = 300;

    /** Key prefix for claim entries stored in Redis. */
    public static final String CLAIM_KEY_PREFIX = "claim:";

    /** Where Service A forwards the claim-checked message. */
    public static final String INTERMEDIARY_URL = "http://127.0.0.1:52925/claimed-messages";

    /** Where Service B forwards the rehydrated message. */
    public static final String FINAL_URL = "http://127.0.0.1:52926/deliveries";
}
