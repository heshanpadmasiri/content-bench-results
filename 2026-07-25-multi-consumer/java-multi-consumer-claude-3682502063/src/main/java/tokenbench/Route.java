package tokenbench;

/**
 * The three fulfillment routes. Each fulfillment type maps to exactly one Kafka
 * topic and one PostgreSQL logical database.
 */
public enum Route {
    SHIPMENT("shipment", "orders.fulfillment.shipment.v1",
            "jdbc:postgresql://127.0.0.1:65030/shipment_ops?sslmode=disable"),
    STORE_PICKUP("store_pickup", "orders.fulfillment.pickup.v1",
            "jdbc:postgresql://127.0.0.1:65030/pickup_ops?sslmode=disable"),
    DIGITAL("digital", "orders.fulfillment.digital.v1",
            "jdbc:postgresql://127.0.0.1:65030/digital_ops?sslmode=disable");

    public final String fulfillmentType;
    public final String topic;
    public final String jdbcUrl;

    Route(String fulfillmentType, String topic, String jdbcUrl) {
        this.fulfillmentType = fulfillmentType;
        this.topic = topic;
        this.jdbcUrl = jdbcUrl;
    }

    public static Route fromFulfillmentType(String type) {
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
