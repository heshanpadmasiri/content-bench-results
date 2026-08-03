package tokenbench;

/** Static configuration for the service. */
public final class Config {
    private Config() {
    }

    public static final int HTTP_PORT = 65028;

    public static final String KAFKA_BOOTSTRAP = "127.0.0.1:65029";
    public static final String CONSUMER_GROUP = "token-bench-multi-consumer";

    public static final String SASL_USERNAME = "tokenbench";
    public static final String SASL_PASSWORD = "tokenbench-secret";

    public static final String DB_USER = "tokenbench";
    public static final String DB_PASSWORD = "tokenbench";

    public static final String SASL_JAAS_CONFIG =
            "org.apache.kafka.common.security.plain.PlainLoginModule required "
                    + "username=\"" + SASL_USERNAME + "\" "
                    + "password=\"" + SASL_PASSWORD + "\";";
}
