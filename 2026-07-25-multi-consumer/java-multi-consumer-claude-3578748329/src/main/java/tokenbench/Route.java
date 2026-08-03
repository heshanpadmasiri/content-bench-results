package tokenbench;

/**
 * The three fulfillment routes. Each maps a top-level {@code fulfillmentType}
 * to its Kafka topic and PostgreSQL (JDBC) URL.
 */
public enum Route {
    SHIPMENT("shipment",
            "orders.fulfillment.shipment.v1",
            "jdbc:postgresql://127.0.0.1:49416/shipment_ops?sslmode=disable"),
    STORE_PICKUP("store_pickup",
            "orders.fulfillment.pickup.v1",
            "jdbc:postgresql://127.0.0.1:49416/pickup_ops?sslmode=disable"),
    DIGITAL("digital",
            "orders.fulfillment.digital.v1",
            "jdbc:postgresql://127.0.0.1:49416/digital_ops?sslmode=disable");

    public final String fulfillmentType;
    public final String topic;
    public final String jdbcUrl;

    Route(String fulfillmentType, String topic, String jdbcUrl) {
        this.fulfillmentType = fulfillmentType;
        this.topic = topic;
        this.jdbcUrl = jdbcUrl;
    }

    /** Returns the route for a fulfillmentType, or {@code null} if unknown. */
    public static Route byType(String type) {
        if (type == null) {
            return null;
        }
        for (Route r : values()) {
            if (r.fulfillmentType.equals(type)) {
                return r;
            }
        }
        return null;
    }
}
