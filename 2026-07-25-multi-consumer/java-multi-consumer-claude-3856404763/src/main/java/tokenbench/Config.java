package tokenbench;

/** Static configuration for the order fulfillment service. */
public final class Config {

    private Config() {}

    public static final int HTTP_PORT = 50059;

    // Kafka
    public static final String KAFKA_BOOTSTRAP = "127.0.0.1:50060";
    public static final String KAFKA_SECURITY_PROTOCOL = "SASL_PLAINTEXT";
    public static final String KAFKA_SASL_MECHANISM = "PLAIN";
    public static final String KAFKA_USERNAME = "tokenbench";
    public static final String KAFKA_PASSWORD = "tokenbench-secret";
    public static final String CONSUMER_GROUP = "token-bench-multi-consumer";

    public static final String SASL_JAAS_CONFIG =
            "org.apache.kafka.common.security.plain.PlainLoginModule required "
                    + "username=\"" + KAFKA_USERNAME + "\" "
                    + "password=\"" + KAFKA_PASSWORD + "\";";

    // Database
    public static final String DB_USER = "tokenbench";
    public static final String DB_PASSWORD = "tokenbench";

    /** One route per fulfillmentType. */
    public enum Route {
        SHIPMENT("shipment",
                "orders.fulfillment.shipment.v1",
                "jdbc:postgresql://127.0.0.1:50061/shipment_ops?sslmode=disable"),
        STORE_PICKUP("store_pickup",
                "orders.fulfillment.pickup.v1",
                "jdbc:postgresql://127.0.0.1:50061/pickup_ops?sslmode=disable"),
        DIGITAL("digital",
                "orders.fulfillment.digital.v1",
                "jdbc:postgresql://127.0.0.1:50061/digital_ops?sslmode=disable");

        public final String fulfillmentType;
        public final String topic;
        public final String jdbcUrl;

        Route(String fulfillmentType, String topic, String jdbcUrl) {
            this.fulfillmentType = fulfillmentType;
            this.topic = topic;
            this.jdbcUrl = jdbcUrl;
        }

        public static Route fromFulfillmentType(String type) {
            for (Route r : values()) {
                if (r.fulfillmentType.equals(type)) {
                    return r;
                }
            }
            return null;
        }
    }
}
