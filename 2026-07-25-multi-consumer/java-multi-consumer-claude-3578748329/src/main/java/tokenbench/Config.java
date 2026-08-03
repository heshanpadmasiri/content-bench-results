package tokenbench;

/** Fixed connection settings shared by the producer and the consumers. */
public final class Config {

    private Config() {
    }

    public static final int HTTP_PORT = 49414;

    public static final String KAFKA_BOOTSTRAP = "127.0.0.1:49415";
    public static final String KAFKA_SECURITY_PROTOCOL = "SASL_PLAINTEXT";
    public static final String KAFKA_SASL_MECHANISM = "PLAIN";
    public static final String KAFKA_USERNAME = "tokenbench";
    public static final String KAFKA_PASSWORD = "tokenbench-secret";
    public static final String KAFKA_GROUP = "token-bench-multi-consumer";

    public static final String KAFKA_JAAS_CONFIG =
            "org.apache.kafka.common.security.plain.PlainLoginModule required "
                    + "username=\"" + KAFKA_USERNAME + "\" "
                    + "password=\"" + KAFKA_PASSWORD + "\";";

    public static final String DB_USER = "tokenbench";
    public static final String DB_PASSWORD = "tokenbench";
}
